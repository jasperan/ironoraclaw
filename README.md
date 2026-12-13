<p align="center">
  <img src="ironoraclaw.png?v=2" alt="IronOraClaw" width="200"/>
</p>

<h1 align="center">IronOraClaw</h1>

<p align="center">
  <strong>Oracle AI Database-powered secure personal AI assistant.</strong> Iron-clad security. Oracle-grade persistence.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Rust-1.98-DEA584?style=for-the-badge&logo=rust&logoColor=white" alt="Rust 1.98" />
  <img src="https://img.shields.io/badge/Oracle_AI_Database-26ai_Free-F80000?style=for-the-badge&logo=oracle&logoColor=white" alt="Oracle AI Database 26ai Free" />
  <img src="https://img.shields.io/badge/backend-Ollama-black?style=for-the-badge" alt="Ollama" />
  <a href="https://docs.oracle.com/en-us/iaas/Content/generative-ai/home.htm"><img src="https://img.shields.io/badge/OCI-GenAI-F80000.svg?style=for-the-badge&logo=oracle&logoColor=white" alt="OCI GenAI" /></a>
  <a href="LICENSE-APACHE"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache%202.0-blue.svg?style=for-the-badge" alt="License: MIT OR Apache-2.0" /></a>
</p>

<p align="center">
  <a href="https://cloud.oracle.com/resourcemanager/stacks/create?zipUrl=https://github.com/jasperan/ironoraclaw/raw/main/deploy/oci/orm/ironoraclaw-orm.zip">
    <img src="https://oci-resourcemanager-plugin.plugins.oci.oraclecloud.com/latest/deploy-to-oracle-cloud.svg" alt="Deploy to Oracle Cloud"/>
  </a>
</p>

---

IronOraClaw is [IronClaw](https://github.com/nearai/ironclaw) with **Oracle AI
Database** as its durable storage plane. IronClaw's Reborn architecture routes
every durable byte through one storage contract (`RootFilesystem`); IronOraClaw
adds a native Oracle implementation of that contract, so conversations,
transcripts, memory documents, events, projections and scheduled triggers all
live in Oracle, with in-database full-text matching and **AI Vector Search**
for semantic recall.

## Architecture at a Glance

> **Full interactive presentation**: Open [`ironclaw-presentation.html`](ironclaw-presentation.html) in your browser for all slides with animations and keyboard navigation. (The deck predates the Reborn rewrite; the storage story below is current.)

<table>
<tr>
<td align="center"><strong>Title</strong><br><img src="docs/slides/01-title.jpg" alt="IronOraClaw Title" width="400"/></td>
<td align="center"><strong>The Pitch</strong><br><img src="docs/slides/02-pitch.jpg" alt="The Pitch" width="400"/></td>
</tr>
<tr>
<td align="center"><strong>System Overview</strong><br><img src="docs/slides/04-architecture.jpg" alt="Architecture" width="400"/></td>
<td align="center"><strong>Channels</strong><br><img src="docs/slides/09-channels.jpg" alt="Channels" width="400"/></td>
</tr>
<tr>
<td align="center"><strong>Defense in Depth</strong><br><img src="docs/slides/18-safety.jpg" alt="Safety" width="400"/></td>
<td align="center"><strong>Core Traits</strong><br><img src="docs/slides/25-traits.jpg" alt="Core Traits" width="400"/></td>
</tr>
</table>

## What lives in Oracle AI Database

| Reborn surface | Oracle implementation |
|---|---|
| Storage fabric (`RootFilesystem`: records, CAS versions, directory listings, atomic subtree creation, multi-key transactions) | `OracleRootFilesystem` (`crates/substrates/ironclaw_filesystem/src/oracle*`) — `MERGE` upserts, optimistic CAS on a version column, `SELECT … FOR UPDATE` transactions |
| Threads, transcripts, memory documents, projects, skills, notifications, outbound state | Domain stores mounted on the Oracle filesystem (`/tenants`, `/engine`, …) |
| Full-text search (`Fts` / `FtsRanked` filters) | Whole-token `REGEXP_LIKE` candidate selection in SQL, ranked with the shared term-coverage score |
| Semantic recall (`VectorNearest`) | `VECTOR` column + `VECTOR_DISTANCE(…, COSINE)` (exact cosine fallback on non-ASSM tablespaces) |
| Durable event log, ordered projections, sequences | Oracle-backed event stores (`RebornEventStoreConfig::OracleFilesystem`) |
| Scheduled triggers (cron, fire claims, run history) | `OracleTriggerRepository` (`crates/domains/ironclaw_triggers/src/oracle.rs`) |

Why Oracle AI Database:

- **AI Vector Search**: semantic recall via `VECTOR_DISTANCE()` next to the
  relational data, in the same transaction.
- **In-database search**: full-text matching over memory and transcripts runs
  in SQL, next to the JSON indexes.
- **ACID transactions**: CAS updates and multi-record invariants commit or roll
  back together; no data loss on crash.
- **Tenant isolation**: every record is scoped by its Reborn mount path.
- **One database, many surfaces**: no separate vector store, queue or search
  index to operate.

The schema is created idempotently on startup; there is no separate migration
command.

## Quick Start (Oracle AI Database)

Prerequisites: Rust 1.98 (pinned by `rust-toolchain.toml`), Node.js 22 with
Corepack/pnpm (WebUI bundle), Docker or Podman, and
[Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client.html)
on `LD_LIBRARY_PATH` (the `oracle` crate loads `libclntsh` at runtime).

```bash
# 1. Build (or: curl -fsSL https://raw.githubusercontent.com/jasperan/ironoraclaw/main/install.sh | bash)
git clone https://github.com/jasperan/ironoraclaw.git && cd ironoraclaw
corepack enable pnpm
cargo build --release -p ironclaw
ln -sf "$PWD/target/release/ironclaw" ~/.local/bin/ironoraclaw

# 2. Start Oracle AI Database 26ai Free and create the ironoraclaw user
export ORACLE_PWD='choose-a-strong-password'
docker compose up oracle-db -d
./scripts/setup-oracle.sh

# 3. Point IronOraClaw at Oracle and onboard
export DATABASE_BACKEND=oracle
export IRONORACLAW_ORACLE_HOST=localhost IRONORACLAW_ORACLE_SERVICE=FREEPDB1
export IRONORACLAW_ORACLE_USER=ironoraclaw IRONORACLAW_ORACLE_PASSWORD="$ORACLE_PWD"
ironoraclaw onboard
ironoraclaw serve
```

The shipping binary keeps upstream's name, `ironclaw` (release, Docker and
smoke-test lanes pin it); `ironoraclaw` is installed as an alias and the CLI
help identifies itself as IronOraClaw.

### Selecting the backend

Oracle is opt-in for the local runtime profiles; without it the runtime keeps
upstream's embedded libSQL database.

| Setting | Meaning |
|---|---|
| `DATABASE_BACKEND=oracle` (or `oracledb`) | Use Oracle AI Database. `DATABASE_BACKEND=libsql` forces the embedded default. |
| `[storage] backend = "oracle"` in `config.toml` | Same, from the boot config. |
| `IRONORACLAW_ORACLE_DSN` | Easy Connect string, TNS alias or Autonomous Database DSN (selects Oracle when set; wins over host/port/service). |
| `IRONORACLAW_ORACLE_HOST` / `_PORT` / `_SERVICE` | Easy Connect parts (defaults `localhost` / `1521` / `FREEPDB1`; a host selects Oracle). |
| `IRONORACLAW_ORACLE_USER` / `_PASSWORD` | Credentials (user defaults to `ironoraclaw`; the password is required). |
| `IRONORACLAW_ORACLE_POOL_MAX` | Session pool size (default 8). |

For Autonomous AI Database set `IRONORACLAW_ORACLE_DSN` to the wallet's service
alias and `TNS_ADMIN` to the unzipped wallet directory.

### Oracle integration tests

```bash
export LD_LIBRARY_PATH=/path/to/instantclient
export IRONORACLAW_TEST_ORACLE_CONNECT=localhost:1521/FREEPDB1
export IRONORACLAW_TEST_ORACLE_USER=ironoraclaw IRONORACLAW_TEST_ORACLE_PASSWORD=...
cargo test -p ironclaw_filesystem --test oracle_root_filesystem_contract
cargo test -p ironclaw_triggers --test repository_contract oracle
python3 -m unittest discover -s tests/conventions -v
```

Without `IRONORACLAW_TEST_ORACLE_CONNECT` the Oracle legs skip, like upstream's
Docker-gated PostgreSQL legs.

## OCI Generative AI (Optional)

IronOraClaw can optionally use **OCI Generative AI** as an LLM backend through
the bundled OpenAI-compatible proxy in [`oci-genai/`](oci-genai/README.md).
Ollama remains the default local backend.

- **Enterprise models**: xAI Grok, Meta Llama, Cohere and others through OCI.
- **OCI-native auth**: uses your `~/.oci/config` profile.
- **Same region as your database**: inference and storage side by side.

```bash
cd oci-genai && uv run --with-requirements requirements.txt python proxy.py   # http://localhost:9999/v1
export LLM_BACKEND=openai_compatible LLM_BASE_URL=http://localhost:9999/v1
export LLM_MODEL=meta.llama-3.3-70b-instruct
```

The proxy enforces origin checks and a bearer token; see
[`oci-genai/README.md`](oci-genai/README.md).

## Deploy to Oracle Cloud

The Resource Manager stack in [`deploy/oci/`](deploy/oci/) provisions an Oracle
Linux instance with Ollama, Oracle AI Database 26ai Free (or Autonomous AI
Database), builds IronOraClaw and runs `ironoraclaw serve` as a systemd service.

## Philosophy

IronClaw is built on a simple principle: **your AI assistant should work for you, not against you**.

In a world where AI systems are increasingly opaque about data handling and aligned with corporate interests, IronClaw takes a different approach:

- **Your data stays yours** - All information is stored locally, encrypted, and never leaves your control
- **Transparency by design** - Open source, auditable, no hidden telemetry or data harvesting
- **Self-expanding capabilities** - Build new tools on the fly without waiting for vendor updates
- **Defense in depth** - Multiple security layers protect against prompt injection and data exfiltration

IronClaw is the AI assistant you can actually trust with your personal and professional life.

## Features

### Security First

- **WASM Sandbox** - Untrusted tools run in isolated WebAssembly containers with capability-based permissions
- **Credential Protection** - Secrets are never exposed to tools; injected at the host boundary with leak detection
- **Prompt Injection Defense** - Pattern detection, content sanitization, and policy enforcement
- **Endpoint Allowlisting** - HTTP requests only to explicitly approved hosts and paths

### Always Available

- **Multi-channel** - REPL, HTTP webhooks, WASM channels (Telegram, Slack), and web gateway
- **Docker Sandbox** - Isolated container execution with per-job tokens and orchestrator/worker pattern
- **Web Gateway** - Browser UI with real-time SSE/WebSocket streaming
- **Routines** - Cron schedules, event triggers, webhook handlers for background automation
- **Heartbeat System** - Proactive background execution for monitoring and maintenance tasks
- **Parallel Jobs** - Handle multiple requests concurrently with isolated contexts
- **Self-repair** - Automatic detection and recovery of stuck operations

### Self-Expanding

- **Dynamic Tool Building** - Describe what you need, and IronClaw builds it as a WASM tool
- **MCP Protocol** - Connect to Model Context Protocol servers for additional capabilities
- **Plugin Architecture** - Drop in new WASM tools and channels without restarting

### Persistent Memory

- **Hybrid Search** - Full-text + vector search using Reciprocal Rank Fusion
- **Workspace Filesystem** - Flexible path-based storage for notes, logs, and context
- **Identity Files** - Maintain consistent personality and preferences across sessions

## Configuration

`ironclaw onboard` is the primary configuration path. It writes Reborn state
under `$HOME/.ironclaw/reborn` by default, stores the selected LLM credential
in the encrypted local secret store, and preserves existing configuration when
it is run again.

Inspect the current setup with:

```bash
ironclaw status
ironclaw models status
ironclaw config list
```

To switch providers after onboarding, select the route and then store its API
key using the hidden prompt:

```bash
ironclaw models set-provider openai --model gpt-5-mini
ironclaw config set openai.api_key
```

Additional settings use the same command. For example:

```bash
ironclaw config set google.client_id YOUR_CLIENT_ID
ironclaw config set google.client_secret
ironclaw config set google.redirect_uri YOUR_REDIRECT_URI
ironclaw config set webui.token --rotate
```

Secret values never accept a positional argument; IronClaw prompts for them
without echoing the value. Channels such as Slack and Telegram have no
configuration-file settings and no CLI enablement key: install the extension
and complete its setup on the WebUI Extensions page, which is what makes the
route serve.

Configuration writes never restart the service automatically. Run
`ironclaw service restart` after a change that affects the running service,
and use `ironclaw config set --help` for the complete list of supported keys.

## Security

IronClaw implements defense in depth to protect your data and prevent misuse.

### WASM Sandbox

All untrusted tools run in isolated WebAssembly containers:

- **Capability-based permissions** - Explicit opt-in for HTTP, secrets, tool invocation
- **Endpoint allowlisting** - HTTP requests only to approved hosts/paths
- **Credential injection** - Secrets injected at host boundary, never exposed to WASM code
- **Leak detection** - Scans requests and responses for secret exfiltration attempts
- **Rate limiting** - Per-tool request limits to prevent abuse
- **Resource limits** - Memory, CPU, and execution time constraints

```
WASM ──► Allowlist ──► Leak Scan ──► Credential ──► Execute ──► Leak Scan ──► WASM
         Validator     (request)     Injector       Request     (response)
```

### Prompt Injection Defense

External content passes through multiple security layers:

- Pattern-based detection of injection attempts
- Content sanitization and escaping
- Policy rules with severity levels (Block/Warn/Review/Sanitize)
- Tool output wrapping for safe LLM context injection

### Data Protection

- All data stored locally in IronClaw's application state
- Secrets encrypted with AES-256-GCM
- No telemetry, analytics, or data sharing
- Full audit log of all tool executions

## Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                          Channels                              │
│  ┌──────┐  ┌──────┐   ┌─────────────┐  ┌─────────────┐         │
│  │ REPL │  │ HTTP │   │WASM Channels│  │ Web Gateway │         │
│  └──┬───┘  └──┬───┘   └──────┬──────┘  │ (SSE + WS)  │         │
│     │         │              │         └──────┬──────┘         │
│     └─────────┴──────────────┴────────────────┘                │
│                              │                                 │
│                    ┌─────────▼─────────┐                       │
│                    │    Agent Loop     │  Intent routing       │
│                    └────┬──────────┬───┘                       │
│                         │          │                           │
│              ┌──────────▼────┐  ┌──▼───────────────┐           │
│              │  Scheduler    │  │ Routines Engine  │           │
│              │(parallel jobs)│  │(cron, event, wh) │           │
│              └──────┬────────┘  └────────┬─────────┘           │
│                     │                    │                     │
│       ┌─────────────┼────────────────────┘                     │
│       │             │                                          │
│   ┌───▼─────┐  ┌────▼────────────────┐                         │
│   │ Local   │  │    Orchestrator     │                         │
│   │Workers  │  │  ┌───────────────┐  │                         │
│   │(in-proc)│  │  │ Docker Sandbox│  │                         │
│   └───┬─────┘  │  │   Containers  │  │                         │
│       │        │  │ ┌───────────┐ │  │                         │
│       │        │  │ │Worker / CC│ │  │                         │
│       │        │  │ └───────────┘ │  │                         │
│       │        │  └───────────────┘  │                         │
│       │        └─────────┬───────────┘                         │
│       └──────────────────┤                                     │
│                          │                                     │
│              ┌───────────▼──────────┐                          │
│              │    Tool Registry     │                          │
│              │  Built-in, MCP, WASM │                          │
│              └──────────────────────┘                          │
└────────────────────────────────────────────────────────────────┘
```

### Core Components

| Component | Purpose |
|-----------|---------|
| **Agent Loop** | Main message handling and job coordination |
| **Router** | Classifies user intent (command, query, task) |
| **Scheduler** | Manages parallel job execution with priorities |
| **Worker** | Executes jobs with LLM reasoning and tool calls |
| **Orchestrator** | Container lifecycle, LLM proxying, per-job auth |
| **Web Gateway** | Browser UI with chat, memory, jobs, logs, extensions, routines |
| **Routines Engine** | Scheduled (cron) and reactive (event, webhook) background tasks |
| **Workspace** | Persistent memory with hybrid search |
| **Safety Layer** | Prompt injection defense and content sanitization |

## Usage

```bash
# Check the background service and print the WebUI login link
ironclaw status

# Start an interactive terminal session
ironclaw repl

# Run one turn
ironclaw run --message "hello"
```

## Development

```bash
# Format code
cargo fmt

# Lint
cargo clippy --all --benches --tests --examples --all-features

# Run tests
createdb ironclaw_test
cargo test

# Run specific test
cargo test test_name
```

- **Channels**: See [docs/channels/overview.mdx](docs/channels/overview.mdx) for setup of Telegram, Discord, and other channels.

## Upstream heritage

IronOraClaw tracks [nearai/ironclaw](https://github.com/nearai/ironclaw) `main` and re-applies the Oracle layer on each sync.

### OpenClaw heritage

IronClaw is a Rust reimplementation inspired by [OpenClaw](https://github.com/openclaw/openclaw). See [FEATURE_PARITY.md](FEATURE_PARITY.md) for the complete tracking matrix.

Key differences:

- **Rust vs TypeScript** - Native performance, memory safety, single binary
- **WASM sandbox vs Docker** - Lightweight, capability-based security
- **PostgreSQL vs SQLite** - Production-ready persistence
- **Security-first design** - Multiple defense layers, credential protection

## Sister Projects

- [PicoOraClaw](https://github.com/jasperan/picooraclaw) -- Go-based, same Oracle pattern
- [ZeroOraClaw](https://github.com/jasperan/zerooraclaw) -- Rust-based, zero-overhead agent
- [OracLaw](https://github.com/jasperan/oraclaw) -- TypeScript + Python sidecar
- [TinyOraClaw](https://github.com/jasperan/tinyoraclaw) -- TypeScript multi-agent

## Credits

- [IronClaw](https://github.com/nearai/ironclaw) -- the secure Rust AI assistant this project is built on
- [Oracle AI Database](https://www.oracle.com/database/) -- the durable storage backbone

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.

---

<div align="center">

[![GitHub](https://img.shields.io/badge/GitHub-jasperan-181717?style=for-the-badge&logo=github&logoColor=white)](https://github.com/jasperan)&nbsp;
[![LinkedIn](https://img.shields.io/badge/LinkedIn-jasperan-0077B5?style=for-the-badge&logo=linkedin&logoColor=white)](https://www.linkedin.com/in/jasperan/)&nbsp;
[![Oracle](https://img.shields.io/badge/Oracle_AI_Database-26ai_Free-F80000?style=for-the-badge&logo=oracle&logoColor=white)](https://www.oracle.com/database/free/)

</div>
