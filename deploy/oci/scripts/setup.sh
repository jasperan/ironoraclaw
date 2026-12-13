#!/bin/bash
# IronOraClaw OCI Instance Setup Script
# Runs via cloud-init on first boot - fully unattended
set -euo pipefail
exec > >(tee -a /var/log/ironoraclaw-setup.log) 2>&1

echo "=== IronOraClaw setup started at $(date) ==="

ORACLE_MODE="${ORACLE_MODE:-freepdb}"
ORACLE_PWD="${ORACLE_PWD:?ORACLE_PWD must be provided by the stack (cloud-init)}"
ADB_DSN="${ADB_DSN:-}"
ADB_WALLET_BASE64="${ADB_WALLET_BASE64:-}"

# -- 1. System packages --
echo "--- Installing system packages ---"
dnf install -y oracle-epel-release-el9
dnf install -y docker-engine git gcc gcc-c++ make wget curl unzip python3 \
  oracle-instantclient-release-el9
dnf install -y oracle-instantclient-basic oracle-instantclient-devel
systemctl enable --now docker
usermod -aG docker opc

# -- 2. Install Rust toolchain --
echo "--- Installing Rust toolchain ---"
export RUSTUP_HOME=/opt/rustup
export CARGO_HOME=/opt/cargo
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
export PATH="/opt/cargo/bin:$PATH"
cat > /etc/profile.d/rust.sh <<'ENVEOF'
export RUSTUP_HOME=/opt/rustup
export CARGO_HOME=/opt/cargo
export PATH="/opt/cargo/bin:$PATH"
ENVEOF
rustc --version
cargo --version

# -- 3. Install Ollama --
echo "--- Installing Ollama ---"
curl -fsSL https://ollama.com/install.sh | sh
systemctl enable --now ollama
sleep 5
ollama pull llama3.2
echo "Ollama ready with llama3.2"

# -- 4. Build IronOraClaw --
echo "--- Building IronOraClaw ---"
# Source builds also need Node.js 22 + pnpm for the WebUI bundle.
dnf module enable -y nodejs:22 && dnf install -y nodejs
corepack enable pnpm
git clone https://github.com/jasperan/ironoraclaw.git /opt/ironoraclaw
cd /opt/ironoraclaw
export ORACLE_HOME=/usr/lib/oracle/23/client64
export LD_LIBRARY_PATH="${ORACLE_HOME}/lib:${LD_LIBRARY_PATH:-}"
cargo build --release -p ironclaw
# The binary keeps upstream's name; `ironoraclaw` is an alias.
install -m 0755 target/release/ironclaw /usr/local/bin/ironclaw
ln -sf /usr/local/bin/ironclaw /usr/local/bin/ironoraclaw
ironoraclaw --version || true

# -- 5. Oracle AI Database --
echo "--- Setting up Oracle AI Database (mode: $ORACLE_MODE) ---"
ENV_FILE=/etc/ironoraclaw.env
install -m 0600 /dev/null "$ENV_FILE"

if [ "$ORACLE_MODE" = "freepdb" ]; then
  docker pull container-registry.oracle.com/database/free:latest
  docker run -d --name oracle-free \
    -p 127.0.0.1:1521:1521 \
    -e ORACLE_PWD="$ORACLE_PWD" \
    -e ORACLE_CHARACTERSET=AL32UTF8 \
    -v oracle-data:/opt/oracle/oradata \
    --restart unless-stopped \
    container-registry.oracle.com/database/free:latest

  echo "Waiting for Oracle AI Database to be ready..."
  TIMEOUT=600
  ELAPSED=0
  while ! docker logs oracle-free 2>&1 | grep -q "DATABASE IS READY"; do
    sleep 10
    ELAPSED=$((ELAPSED + 10))
    echo "  Waiting... ${ELAPSED}s"
    if [ "$ELAPSED" -ge "$TIMEOUT" ]; then
      echo "ERROR: Oracle AI Database timed out after ${TIMEOUT}s"
      docker logs oracle-free --tail 50
      exit 1
    fi
  done

  # ASSM tablespace (VECTOR columns need it) + application user.
  ORACLE_PWD="$ORACLE_PWD" ORACLE_CONTAINER=oracle-free ./scripts/setup-oracle.sh

  cat > "$ENV_FILE" <<ENVEOF
DATABASE_BACKEND=oracle
IRONORACLAW_ORACLE_HOST=localhost
IRONORACLAW_ORACLE_PORT=1521
IRONORACLAW_ORACLE_SERVICE=FREEPDB1
IRONORACLAW_ORACLE_USER=ironoraclaw
IRONORACLAW_ORACLE_PASSWORD=${ORACLE_PWD}
ENVEOF

elif [ "$ORACLE_MODE" = "adb" ]; then
  # Autonomous AI Database: wallet and DSN provided by Terraform.
  WALLET_DIR="/home/opc/.ironoraclaw/wallet"
  if [ -n "$ADB_WALLET_BASE64" ]; then
    mkdir -p "$WALLET_DIR"
    echo "$ADB_WALLET_BASE64" | base64 -d > "$WALLET_DIR/wallet.zip"
    (cd "$WALLET_DIR" && unzip -o wallet.zip)
    chown -R opc:opc "$WALLET_DIR"
  fi
  cat > "$ENV_FILE" <<ENVEOF
DATABASE_BACKEND=oracle
IRONORACLAW_ORACLE_DSN=${ADB_DSN}
IRONORACLAW_ORACLE_USER=ironoraclaw
IRONORACLAW_ORACLE_PASSWORD=${ORACLE_PWD}
TNS_ADMIN=${WALLET_DIR}
ENVEOF
fi

cat >> "$ENV_FILE" <<'ENVEOF'
LLM_BACKEND=ollama
OLLAMA_MODEL=llama3.2
IRONCLAW_REBORN_SERVE_HOST=0.0.0.0
IRONCLAW_REBORN_SERVE_PORT=8080
ENVEOF

# -- 6. Install and start the serve systemd service --
# The schema (filesystem, events, triggers, vector index) is created by the
# runtime on first start; no separate migration step.
echo "--- Installing ironoraclaw service ---"
cat > /etc/systemd/system/ironoraclaw.service <<'UNIT'
[Unit]
Description=IronOraClaw (IronClaw on Oracle AI Database)
After=network-online.target docker.service ollama.service
Wants=network-online.target

[Service]
Type=simple
User=opc
Environment=HOME=/home/opc
Environment=LD_LIBRARY_PATH=/usr/lib/oracle/23/client64/lib
EnvironmentFile=/etc/ironoraclaw.env
ExecStart=/usr/local/bin/ironoraclaw serve
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now ironoraclaw

# -- 7. Done --
echo "=== IronOraClaw setup completed at $(date) ==="
touch /var/log/ironoraclaw-setup-complete
