# IronOraClaw
Rust fork of IronClaw: Oracle AI Database is the primary store, libSQL the secondary one, PostgreSQL (`postgres` feature) only for upstream compatibility.
Lint: `cargo fmt --all -- --check` and `cargo clippy --all-targets` (zero warnings).
Test: `cargo test --lib` (unit; a cold Rust build takes many minutes), `python3 -m unittest discover -s tests/conventions` (architecture rules), `python3 -m unittest discover -s oci-genai` (OCI GenAI proxy).
- Persistence: every new persistence feature must implement the Oracle backend first (`src/db/oracle/`, one file per `Database` sub-trait).
- The inherited docs `src/db/CLAUDE.md` and `.claude/rules/database.md` still say every persistence feature must support PostgreSQL and libSQL; on conflict this file wins.
- Module-specific initialization (DB connection, transport, channel setup) is a public factory function in the owning module; `src/main.rs` and `src/app.rs` only orchestrate. `#[cfg(feature = ...)]` branching stays inside the module that owns the abstraction.
- Oracle ADB mode (`IRONORACLAW_ORACLE_MODE=adb`) is implemented but untested end to end, and no test in this repo connects to a live Oracle.
- Read a module's spec (`src/<module>/CLAUDE.md` or `README.md`) before changing it; the spec wins over code comments.
- Prefer extending existing traits and registries over hardcoding one integration; ask when the intended level of abstraction is unclear.
- Style: `crate::` imports across modules (`super::` only in tests and intra-module references), no `pub use` re-exports unless a downstream crate needs them, enums and newtypes over strings, comments only for non-obvious logic.
