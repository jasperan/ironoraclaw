"""Repository conventions that used to be CLAUDE.md prose, enforced by scanning the source tree.

Stdlib only and no Rust toolchain needed (it reads text), so it runs in well under a second:

    python3 -m unittest discover -s tests/conventions -v
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
ORACLE_DIR = SRC / "db" / "oracle"


def blank_non_code(src: str) -> str:
    """Replace comments, string literals and char literals of Rust source with spaces.

    Newlines are kept, so offsets and line numbers still match the original text, and brace or
    paren matching and token searches only see code.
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
            out.append(blank(src[i:j]))
            i = j
        elif src[i] == '"':
            j = i + 1
            while j < n and src[j] != '"':
                j += 2 if src[j] == "\\" else 1
            out.append(blank(src[i : j + 1]))
            i = j + 1
        elif src[i] == "'" and (m := char_lit.match(src, i)) is not None:
            out.append(blank(m.group(0)))
            i = m.end()
        else:
            out.append(src[i])
            i += 1
    return "".join(out)


def rust_files(base: Path):
    for path in sorted(base.rglob("*.rs")):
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
    """The `oracle` crate is synchronous, so the async store impls must hop to a blocking thread."""

    def oracle_sources(self):
        files = [(rel, text) for rel, text in rust_files(ORACLE_DIR)]
        self.assertTrue(files, f"no Rust files under {ORACLE_DIR}")
        return files

    def test_connection_only_used_inside_spawn_blocking(self):
        offenders = []
        for rel, text in self.oracle_sources():
            if rel.endswith("/connection.rs"):  # the manager itself: synchronous by design
                continue
            code = blank_non_code(text)
            blocking = [
                (m.end() - 1, matching_paren(code, m.end() - 1))
                for m in re.finditer(r"\bspawn_blocking\s*\(", code)
            ]
            for m in re.finditer(r"\.conn\s*\(\s*\)", code):
                if not any(lo < m.start() < hi for lo, hi in blocking):
                    offenders.append(f"{rel}:{line_of(text, m.start())}")
        self.assertEqual(
            offenders,
            [],
            "OracleConnectionManager::conn() reached outside tokio::task::spawn_blocking; "
            "the oracle crate blocks, so every call must run on a blocking thread",
        )

    SQL_TYPES = {
        "VARCHAR2", "VARCHAR", "NVARCHAR2", "NUMBER", "INTEGER", "CLOB", "NCLOB", "BLOB", "RAW",
        "DATE", "TIMESTAMP", "BOOLEAN", "JSON",
    }  # fmt: skip

    def test_sql_uses_oracle_dialect(self):
        offenders = []
        for rel, text in self.oracle_sources():
            # DML `RETURNING x INTO :out`; `JSON_VALUE(... RETURNING <type>)` is the only other use
            for m in re.finditer(r"(?i)\bRETURNING\s+([^\"]*)", text):
                first = re.match(r"\w+", m.group(1))
                if first and first.group(0).upper() in self.SQL_TYPES:
                    continue
                if not re.search(r"(?i)\bINTO\b", m.group(1)):
                    offenders.append(f"{rel}:{line_of(text, m.start())}: RETURNING without INTO")
            # Oracle AI Vector Search (VECTOR, VECTOR_DISTANCE), never pgvector or libSQL vectors
            for m in re.finditer(r"(?i)pgvector|F32_BLOB|vector_top_k|libsql_vector_idx|<=>|<->|<#>", text):
                offenders.append(f"{rel}:{line_of(text, m.start())}: {m.group(0)!r}")
        self.assertEqual(
            offenders,
            [],
            "PostgreSQL/libSQL SQL in the Oracle backend: use `RETURNING ... INTO :out` and "
            "VECTOR_DISTANCE()",
        )


class SafetyShimTest(unittest.TestCase):
    """Safety logic lives in crates/ironclaw_safety; `crate::safety` is a back-compat re-export."""

    # Files that still import through the shim. This list may only shrink: new code imports
    # `ironclaw_safety::...` directly, and migrating a file means deleting its entry here.
    SHIM_USERS = frozenset(
        """
        src/agent/agent_loop.rs src/agent/dispatcher.rs src/agent/scheduler.rs
        src/agent/thread_ops.rs src/app.rs src/channels/wasm/wrapper.rs
        src/channels/web/log_layer.rs src/lib.rs src/testing/mod.rs src/tools/builtin/http.rs
        src/tools/execute.rs src/tools/wasm/wrapper.rs src/worker/container.rs src/worker/job.rs
        src/workspace/mod.rs
        """.split()
    )

    def actual_users(self):
        return {
            rel
            for rel, text in rust_files(SRC)
            if "crate::safety" in text and re.search(r"\bcrate::safety\b", blank_non_code(text))
        }

    def test_no_new_users_of_the_safety_shim(self):
        new = sorted(self.actual_users() - self.SHIM_USERS)
        self.assertEqual(
            new, [], "import from `ironclaw_safety::...` directly instead of `crate::safety::...`"
        )

    def test_shim_user_list_has_no_stale_entries(self):
        stale = sorted(self.SHIM_USERS - self.actual_users())
        self.assertEqual(stale, [], "no longer use the shim: delete them from SHIM_USERS")


class RootAgentFileTest(unittest.TestCase):
    def test_paths_named_in_claude_md_exist(self):
        text = (ROOT / "CLAUDE.md").read_text(encoding="utf-8")
        missing = []
        for token in sorted(set(re.findall(r"`([^`\s]+)`", text))):
            if re.search(r"[*<>{}$=:|]|^[~.]{1,2}/|^https?:|\.\.\.", token):
                continue
            if "/" in token or re.search(r"\.(md|rs|toml|json|py|sh|yml|example)$", token):
                if not (ROOT / token).exists():
                    missing.append(token)
        self.assertEqual(missing, [], "CLAUDE.md names paths that do not exist")


if __name__ == "__main__":
    unittest.main()
