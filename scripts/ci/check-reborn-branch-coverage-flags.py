#!/usr/bin/env python3
"""Require the crash-safe Rust/LLVM branch coverage command shape."""

from __future__ import annotations

import argparse
import pathlib
import sys

DEFAULT_PATHS = (
    pathlib.Path(".github/workflows/coverage.yml"),
    pathlib.Path(".github/workflows/reborn-tests.yml"),
    pathlib.Path("scripts/ci/reborn-coverage-lane-run.sh"),
)
PINNED_BRANCH_TOOLCHAIN = "nightly-2026-11-24"


def logical_lines(text: str) -> list[str]:
    return text.replace("\\\n", " ").splitlines()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("paths", nargs="*", type=pathlib.Path)
    args = parser.parse_args()
    paths = tuple(args.paths) or DEFAULT_PATHS
    exports: list[tuple[pathlib.Path, int, str]] = []
    toolchains: list[tuple[pathlib.Path, int, str]] = []
    failures: list[str] = []
    for path in paths:
        if not path.is_file():
            failures.append(f"branch coverage source is missing: {path}")
            continue
        source = path.read_text()
        if path.as_posix().endswith(".github/workflows/coverage.yml"):
            shipping_markers = (
                "cargo build --ignore-rust-version -p ironclaw --bin ironclaw",
                "cargo llvm-cov clean --profraw-only",
                'pytest "${reborn_e2e_tests[@]}"',
                "profraw_count=$(find target/ -name '*.profraw'",
            )
            marker_positions = [source.find(marker) for marker in shipping_markers]
            if any(position < 0 for position in marker_positions):
                failures.append(
                    f"{path}: shipping E2E coverage must build, clear build-time "
                    "profiles, run pytest, and then verify profraw discovery"
                )
            elif marker_positions != sorted(marker_positions):
                failures.append(
                    f"{path}: shipping E2E coverage must clear build-time profiles "
                    "after build and verify new profiles only after pytest"
                )
        for line_number, line in enumerate(logical_lines(source), start=1):
            stripped = line.strip()
            if stripped.startswith("toolchain: nightly-"):
                toolchain = stripped.removeprefix("toolchain: ")
                toolchains.append((path, line_number, toolchain))
                if toolchain != PINNED_BRANCH_TOOLCHAIN:
                    failures.append(
                        f"{path}:{line_number}: branch coverage must pin "
                        f"{PINNED_BRANCH_TOOLCHAIN} (LLVM 23); LLVM 21 and 22 "
                        "crash on async_trait branch mappings"
                    )
            if (
                "cargo llvm-cov" in line
                and "--branch" in line
                and "--lcov" in line
            ):
                exports.append((path, line_number, line.strip()))
                if "--skip-functions" not in line:
                    failures.append(
                        f"{path}:{line_number}: branch LCOV export must use "
                        "--skip-functions because llvm-cov crashes on "
                        "function records without a code region"
                    )
                test_position = line.find(" test ")
                ignore_rust_version_position = line.find("--ignore-rust-version")
                if (
                    "llvm-cov report" not in line
                    and (
                        test_position < 0
                        or ignore_rust_version_position < test_position
                    )
                ):
                    failures.append(
                        f"{path}:{line_number}: the pinned coverage compiler "
                        "must pass --ignore-rust-version after the test "
                        "subcommand"
                    )
    if not exports:
        failures.append("no branch LCOV exports discovered")
    if len(toolchains) != 4:
        failures.append(
            f"expected 4 pinned branch coverage toolchains, found {len(toolchains)}"
        )
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    print(
        f"Reborn branch coverage export check passed "
        f"({len(exports)} exports, {len(toolchains)} pinned LLVM 23 toolchains)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
