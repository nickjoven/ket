#!/usr/bin/env python3
"""Passive mechanical-verifier wrapper for ket.evaluation/v1.

Runs a command (e.g., cargo test, pytest, lean), stores a canonical JSON
execution receipt (command, exit_code, stdout, stderr) in ket CAS, and records
a `ket.evaluation/v1` receipt with `--class mechanical`.

Standard-library only. Exits with the wrapped command's exit code.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path


def run_ket(ket_bin: str, ket_home: str | None, args: list[str], stdin_bytes: bytes | None = None) -> str:
    cmd = [ket_bin]
    if ket_home:
        cmd.extend(["--home", ket_home])
    cmd.extend(args)
    res = subprocess.run(
        cmd,
        input=stdin_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(
            f"ket command failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr.decode('utf-8', 'replace')}"
        )
    return res.stdout.decode("utf-8").strip()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run a mechanical verifier command and record a ket.evaluation/v1 receipt."
    )
    parser.add_argument("--target", required=True, help="Target DAG node CID to evaluate")
    parser.add_argument("--verifier", required=True, help="Stable verifier identifier (e.g. cargo-test:ket-dag)")
    parser.add_argument("--context", help="Optional context manifest CID")
    parser.add_argument("--verifier-version", help="Optional verifier version CID")
    parser.add_argument("--agent", default="ket-exec-eval", help="Agent name recorded on the evaluation node")
    parser.add_argument("--ket", default="ket", help="Path to ket executable")
    parser.add_argument("--ket-home", help="Optional path to .ket directory")
    parser.add_argument("--summary", help="Optional custom summary (defaults to command + exit code)")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to execute (prefix with --)")
    ns = parser.parse_args()

    command = list(ns.cmd)
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("provide a command to execute after --")

    proc = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    verdict = "pass" if proc.returncode == 0 else "fail"

    evidence_obj = {
        "schema": "ket.exec-evidence/v1",
        "command": command,
        "exit_code": proc.returncode,
        "stdout": proc.stdout.decode("utf-8", errors="replace"),
        "stderr": proc.stderr.decode("utf-8", errors="replace"),
    }
    evidence_bytes = json.dumps(
        evidence_obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")

    evidence_cid = run_ket(ns.ket, ns.ket_home, ["put", "-"], stdin_bytes=evidence_bytes)

    summary = ns.summary or f"{' '.join(command)} -> exit {proc.returncode}"
    eval_args = [
        "--json",
        "eval",
        "record",
        "--target",
        ns.target,
        "--class",
        "mechanical",
        "--verifier",
        ns.verifier,
        "--verdict",
        verdict,
        "--evidence",
        evidence_cid,
        "--summary",
        summary,
        "--agent",
        ns.agent,
    ]
    if ns.context:
        eval_args.extend(["--context", ns.context])
    if ns.verifier_version:
        eval_args.extend(["--verifier-version", ns.verifier_version])

    out = run_ket(ns.ket, ns.ket_home, eval_args)
    sys.stdout.write(out + "\n")
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
