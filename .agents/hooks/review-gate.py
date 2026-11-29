#!/usr/bin/env python3
"""Deterministic code-review gate for Antigravity PreToolUse and Stop hooks.

Tracks a SHA-256 hash of all current workspace changes (tracked diffs + untracked
non-ignored files) in `.git/.agy-review-stamp`.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

STAMP_REL_PATH = Path(".git/.agy-review-stamp")
GIT_COMMIT_RE = re.compile(r"(?:^|[;&|\s])git\s+(?:-\S+\s+)*commit\b")


def resolve_repo_root(hint_cwd: str | None = None) -> Path:
    """Resolve the Git repository root from hint_cwd or script location."""
    start_dir = Path(hint_cwd) if hint_cwd else Path(__file__).resolve().parents[2]
    result = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        cwd=start_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 0 and result.stdout.strip():
        return Path(result.stdout.strip())
    return Path(__file__).resolve().parents[2]


def compute_workspace_diff_hash(repo_root: Path) -> tuple[str | None, bool]:
    """Return (sha256_hex_or_none, has_changes) for the current workspace."""
    status_proc = subprocess.run(
        ["git", "status", "--porcelain=v1", "-z"],
        cwd=repo_root,
        capture_output=True,
        check=False,
    )
    if status_proc.returncode != 0:
        return None, False

    raw_status = status_proc.stdout
    if not raw_status:
        return None, False

    hasher = hashlib.sha256()
    hasher.update(b"STATUS\0")
    hasher.update(raw_status)

    diff_proc = subprocess.run(
        ["git", "diff", "HEAD", "--binary"],
        cwd=repo_root,
        capture_output=True,
        check=False,
    )
    hasher.update(b"\0DIFF_HEAD\0")
    hasher.update(diff_proc.stdout)

    entries = raw_status.split(b"\0")
    idx = 0
    while idx < len(entries):
        entry = entries[idx]
        idx += 1
        if not entry:
            continue
        code = entry[:2].decode("utf-8", errors="replace")
        rel_path = entry[3:].decode("utf-8", errors="replace")
        if code.startswith("R") or code.startswith("C"):
            # Skip the second NUL-delimited path for renames/copies.
            idx += 1
        if code == "??":
            file_path = repo_root / rel_path
            hasher.update(b"\0UNTRACKED\0")
            hasher.update(rel_path.encode("utf-8"))
            hasher.update(b"\0")
            if file_path.is_file():
                hasher.update(file_path.read_bytes())

    return hasher.hexdigest(), True


def read_stamp(repo_root: Path) -> str | None:
    """Read the recorded review diff hash if present."""
    stamp_path = repo_root / STAMP_REL_PATH
    if not stamp_path.is_file():
        return None
    return stamp_path.read_text(encoding="utf-8").strip()


def write_stamp(repo_root: Path) -> int:
    """Record the current workspace diff hash as reviewed."""
    diff_hash, has_changes = compute_workspace_diff_hash(repo_root)
    stamp_path = repo_root / STAMP_REL_PATH
    if not has_changes or diff_hash is None:
        if stamp_path.exists():
            stamp_path.unlink()
        print("No workspace changes to mark.")
        return 0
    stamp_path.write_text(f"{diff_hash}\n", encoding="utf-8")
    print(f"Marked review stamp for diff {diff_hash[:12]}.")
    return 0


def handle_pre_tool_use(payload: dict, repo_root: Path) -> dict:
    """Deny `git commit` if the current diff hash has not been approved."""
    tool_call = payload.get("toolCall") or {}
    if tool_call.get("name") != "run_command":
        return {"decision": "allow"}

    args = tool_call.get("args") or {}
    cmd = args.get("CommandLine") or ""
    if not GIT_COMMIT_RE.search(cmd):
        return {"decision": "allow"}

    diff_hash, has_changes = compute_workspace_diff_hash(repo_root)
    if not has_changes:
        return {"decision": "allow"}

    if read_stamp(repo_root) == diff_hash:
        return {"decision": "allow"}

    return {
        "decision": "deny",
        "reason": (
            "Independent code-reviewer (model: pro) approval is required for the "
            "current diff before running `git commit`. Run `code-reviewer`, resolve "
            "BLOCKER/MAJOR findings, and stamp with "
            "`python3 .agents/hooks/review-gate.py --mark`."
        ),
    }


def handle_stop(payload: dict, repo_root: Path) -> dict:
    """Allow stopping; git commit is gated deterministically via PreToolUse."""
    return {}


def main() -> int:
    if len(sys.argv) > 1 and sys.argv[1] == "--mark":
        repo_root = resolve_repo_root(os.getcwd())
        return write_stamp(repo_root)

    raw_stdin = sys.stdin.read().strip()
    if not raw_stdin:
        print("{}")
        return 0

    payload = json.loads(raw_stdin)
    repo_root = resolve_repo_root(payload.get("cwd"))
    event = payload.get("hookEventName")

    if event == "PreToolUse":
        response = handle_pre_tool_use(payload, repo_root)
    elif event == "Stop":
        response = handle_stop(payload, repo_root)
    else:
        response = {}

    print(json.dumps(response))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
