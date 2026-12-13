"""IronOraClaw repository conventions, enforced by scanning the source tree.

They pin the Oracle AI Database layer that every upstream sync has to carry
forward (backend placement, async discipline, SQL dialect, composition wiring)
plus the safety-fixture hygiene the fork applies on top of upstream.

Stdlib only and no Rust toolchain needed (it reads text), so it runs in well under a second:

    python3 -m unittest discover -s tests/conventions -v
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FS_CRATE = ROOT / "crates" / "substrates" / "ironclaw_filesystem"
TRIGGERS_CRATE = ROOT / "crates" / "domains" / "ironclaw_triggers"
SAFETY_CRATE = ROOT / "crates" / "substrates" / "ironclaw_safety"
COMPOSITION = ROOT / "crates" / "app" / "ironclaw_composition" / "src"
ORACLE_SOURCES = (
    FS_CRATE / "src" / "oracle.rs",
    FS_CRATE / "src" / "oracle",
    TRIGGERS_CRATE / "src" / "oracle.rs",
)


def blank_non_code(src: str, keep_strings: bool = False) -> str:
    """Replace comments, string literals and char literals of Rust source with spaces.

    Newlines are kept, so offsets and line numbers still match the original text, and brace or
    paren matching and token searches only see code. With ``keep_strings`` only comments are
    blanked, which is what SQL-dialect scans want (the SQL lives in string literals).
    """

    def blank(s: str) -> str:
        return re.sub(r"[^\n]", " ", s)

    raw_start = re.compile(r"(?<![A-Za-z0-9_])b?r(#*)\"")
    char_lit = re.compile(r"'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^\\'\n])'")
    out, i, n = [], 0, len(src)
    while i < n:
        if src.startswith("//", i):
            j = src.find("\n", i)
            j = n if j < 0 else j
            out.append(blank(src[i:j]))
            i = j
        elif src.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if src.startswith("/*", j):
                    depth, j = depth + 1, j + 2
                elif src.startswith("*/", j):
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            out.append(blank(src[i:j]))
            i = j
        elif (m := raw_start.match(src, i)) is not None:
            end = src.find('"' + m.group(1), m.end())
            j = n if end < 0 else end + 1 + len(m.group(1))
            out.append(src[i:j] if keep_strings else blank(src[i:j]))
            i = j
        elif src[i] == '"':
            j = i + 1
            while j < n and src[j] != '"':
                j += 2 if src[j] == "\\" else 1
            out.append(src[i : j + 1] if keep_strings else blank(src[i : j + 1]))
            i = j + 1
        elif src[i] == "'" and (m := char_lit.match(src, i)) is not None:
            out.append(blank(m.group(0)))
            i = m.end()
        else:
            out.append(src[i])
            i += 1
    return "".join(out)


def rust_files(*bases: Path):
    for base in bases:
        paths = [base] if base.is_file() else sorted(base.rglob("*.rs"))
        for path in paths:
            yield path.relative_to(ROOT).as_posix(), path.read_text(encoding="utf-8")


def line_of(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def matching_paren(code: str, open_at: int) -> int:
    depth = 0
    for k in range(open_at, len(code)):
        if code[k] == "(":
            depth += 1
        elif code[k] == ")":
            depth -= 1
            if depth == 0:
                return k
    return len(code)

def matching_brace(code: str, open_at: int) -> int:
    depth = 0
    for k in range(open_at, len(code)):
        if code[k] == "{":
            depth += 1
        elif code[k] == "}":
            depth -= 1
            if depth == 0:
                return k
    return len(code)


class BlankNonCodeTest(unittest.TestCase):
    def test_comments_strings_and_chars_are_blanked_but_lifetimes_survive(self):
        src = (
            "let a = \".conn()\"; // .conn()\n"
            "/* .conn() /* nested */ .conn() */ let b = r#\".conn() \" still\"#;\n"
            "let c = '\"'; let d: &'a str = x.conn();\n"
        )
        code = blank_non_code(src)
        self.assertEqual(len(code), len(src))
        self.assertEqual(code.count("\n"), src.count("\n"))
        self.assertEqual(code.count(".conn()"), 1)
        self.assertIn("&'a str", code)


class OracleBackendTest(unittest.TestCase):
    """The `oracle` crate is synchronous, so every pool checkout must run on a blocking thread."""

    def oracle_sources(self):
        files = list(rust_files(*ORACLE_SOURCES))
        self.assertGreaterEqual(len(files), 5, f"Oracle backend sources missing: {ORACLE_SOURCES}")
        return files

    def test_pool_checkout_only_inside_spawn_blocking(self):
        offenders = []
        for rel, text in self.oracle_sources():
            code = blank_non_code(text)
            allowed = [
                (m.end() - 1, matching_paren(code, m.end() - 1))
                for m in re.finditer(r"\bspawn_blocking\s*\(", code)
            ]
            # `OracleConnectionPool::get` is the synchronous checkout helper itself; its callers
            # are what must sit inside spawn_blocking.
            for m in re.finditer(r"\bfn\s+get\s*\(\s*&self\s*\)[^{]*\{", code):
                allowed.append((m.end() - 1, matching_brace(code, m.end() - 1)))
            for m in re.finditer(r"\bpool\s*\.\s*get\s*\(\s*\)", code):
                if not any(lo < m.start() < hi for lo, hi in allowed):
                    offenders.append(f"{rel}:{line_of(text, m.start())}")
        self.assertEqual(
            offenders,
            [],
            "Oracle pool checkout reached outside tokio::task::spawn_blocking; "
            "the oracle crate blocks, so every call must run on a blocking thread",
        )

    SQL_TYPES = {
        "VARCHAR2", "VARCHAR", "NVARCHAR2", "NUMBER", "INTEGER", "CLOB", "NCLOB", "BLOB", "RAW",
        "DATE", "TIMESTAMP", "BOOLEAN", "JSON",
    }  # fmt: skip

    FOREIGN_SQL = re.compile(
        r"(?i)pgvector|F32_BLOB|vector_top_k|libsql_vector_idx|<=>|<->|<#>|ON\s+CONFLICT"
        r"|IS\s+(?:NOT\s+)?DISTINCT\s+FROM|\bLIMIT\s+[:?$\d]|\$\d+\b|\bJSONB\b|\bBYTEA\b"
        r"|\bTIMESTAMPTZ\b|\bBIGSERIAL\b|\bAUTOINCREMENT\b|\bNVARCHAR2\b"
    )

    def test_sql_uses_oracle_dialect(self):
        offenders = []
        for rel, text in self.oracle_sources():
            code = blank_non_code(text, keep_strings=True)
            # DML `RETURNING x INTO :out`; `JSON_VALUE(... RETURNING <type>)` is the only other use
            for m in re.finditer(r"(?i)\bRETURNING\s+([^\"]*)", code):
                first = re.match(r"\w+", m.group(1))
                if first and first.group(0).upper() in self.SQL_TYPES:
                    continue
                if not re.search(r"(?i)\bINTO\b", m.group(1)):
                    offenders.append(f"{rel}:{line_of(text, m.start())}: RETURNING without INTO")
            # Oracle AI Vector Search (VECTOR, VECTOR_DISTANCE), MERGE upserts, DECODE null-safe
            # equality, FETCH FIRST paging and VARCHAR2 columns; never PostgreSQL/libSQL SQL.
            for m in self.FOREIGN_SQL.finditer(code):
                offenders.append(f"{rel}:{line_of(text, m.start())}: {m.group(0)!r}")
        self.assertEqual(
            offenders,
            [],
            "PostgreSQL/libSQL SQL in the Oracle backend: use MERGE, DECODE(), FETCH FIRST, "
            "`RETURNING ... INTO :out`, VARCHAR2 and VECTOR_DISTANCE()",
        )

    def test_oracle_backend_stays_wired_into_composition(self):
        """An upstream sync that drops one of these silently turns Oracle back off."""
        expectations = {
            FS_CRATE / "src" / "lib.rs": ["OracleRootFilesystem", "OracleConnectionPool"],
            TRIGGERS_CRATE / "src" / "lib.rs": ["OracleTriggerRepository"],
            COMPOSITION / "filesystem_assembly.rs": ["DurableBackend::Oracle"],
            COMPOSITION / "backend_store_assembly.rs": ["OracleTriggerRepository::new"],
            COMPOSITION / "input.rs": ["resolve_oracle_storage", "oracle_database"],
            ROOT / "crates" / "app" / "ironclaw_config" / "src" / "oracle_storage.rs": [
                "IRONORACLAW_ORACLE_PASSWORD"
            ],
            ROOT / "crates" / "events" / "ironclaw_event_store" / "src" / "lib.rs": [
                "OracleFilesystem"
            ],
            ROOT / "crates" / "app" / "ironclaw_config" / "src" / "config_file.rs": [
                "StorageBackend::Oracle"
            ],
            ROOT / "crates" / "app" / "ironclaw_cli" / "src" / "runtime" / "mod.rs": [
                "with_oracle_database_from_config_and_env"
            ],
        }
        missing = [
            f"{path.relative_to(ROOT).as_posix()}: {needle}"
            for path, needles in expectations.items()
            for needle in needles
            if needle not in path.read_text(encoding="utf-8")
        ]
        self.assertEqual(missing, [], "Oracle AI Database wiring was lost")


class SafetyFixtureTest(unittest.TestCase):
    """Test fixtures build credential-shaped strings by concatenation.

    A contiguous realistic key in the tree trips secret scanners (GitHub push protection) and
    teaches nothing the split form does not, so the fork keeps them split.
    """

    REALISTIC_SECRET = re.compile(r"AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{36}|sk-proj-[A-Za-z0-9_-]{20,}")

    def test_no_contiguous_realistic_secrets_in_safety_fixtures(self):
        offenders = []
        roots = [SAFETY_CRATE / "src", SAFETY_CRATE / "fuzz" / "corpus"]
        for root in roots:
            self.assertTrue(root.exists(), f"missing {root}")
            for path in sorted(p for p in root.rglob("*") if p.is_file()):
                text = path.read_text(encoding="utf-8", errors="replace")
                for m in self.REALISTIC_SECRET.finditer(text):
                    rel = path.relative_to(ROOT).as_posix()
                    offenders.append(f"{rel}:{line_of(text, m.start())}")
        self.assertEqual(offenders, [], "split credential-shaped fixtures with concat!()")


class RootAgentFileTest(unittest.TestCase):
    def test_paths_named_in_claude_md_exist(self):
        text = (ROOT / "CLAUDE.md").read_text(encoding="utf-8")
        # Upstream's guidance checker marks deliberately-absent paths (git-ignored local state)
        # with `check-guidance: path-ok`; honour the same marker.
        lines = [line for line in text.splitlines() if "check-guidance: path-ok" not in line]
        missing = []
        for token in sorted(set(re.findall(r"`([^`\s]+)`", "\n".join(lines)))):
            if re.search(r"[*<>{}$=:|]|^[~.]{1,2}/|^https?:|\.\.\.", token):
                continue
            if "/" in token or re.search(r"\.(md|rs|toml|json|py|sh|yml|example)$", token):
                if not (ROOT / token).exists():
                    missing.append(token)
        self.assertEqual(missing, [], "CLAUDE.md names paths that do not exist")


if __name__ == "__main__":
    unittest.main()
