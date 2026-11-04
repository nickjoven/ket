#!/usr/bin/env python3
"""qkl1 fake external provider and a reference durable client.

Implements the frozen contract's recovery-review interface (protocol.md,
"Fake provider interface for recovery review"):

    FakeProvider(store_dir, idempotency: bool)
    send(request_id, idempotency_key_or_none, payload) -> effect_id
    reconcile(request_id) -> {"status": "found"|"absent", "effect_id": str|None}

Every call is appended to requests.jsonl and every logical effect to
effects.jsonl, each line fsynced, so "requests >= effects" and "one effect
per key" are checkable after a crash. The hooks `before_send` and
`after_effect_before_reply` crash the process for real (SIGKILL) when named
in the QKL1_CRASH environment variable.

DurableClient is the reference caller the cases drive: it journals
`started` before sending, `outcome` after the reply, and on recovery from
an unacknowledged attempt it either resends under the same idempotency key
or, without provider idempotency, records `reconciliation_required` and
asks the provider. It never treats an unconfirmed effect as success.

CLI (one logical operation per process, so crashes are real):
    fake_provider.py run --dir D --payload P [--idempotent] [--no-reconcile]
                         [--provider-down]
"""

import argparse
import hashlib
import json
import os
import signal
import sys
from pathlib import Path


def _append(path, record):
    line = json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line.encode())
        os.fsync(fd)
    finally:
        os.close(fd)


def _read(path):
    if not Path(path).exists():
        return []
    out = []
    for line in Path(path).read_text().splitlines():
        if line.strip():
            out.append(json.loads(line))
    return out


def _hook(name):
    if os.environ.get("QKL1_CRASH") == name:
        os.kill(os.getpid(), signal.SIGKILL)


def payload_hash(payload):
    return hashlib.sha256(payload.encode()).hexdigest()


class KeyConflict(Exception):
    """Same idempotency key reused with a different payload."""


class ProviderDown(Exception):
    """The provider cannot be reached; nothing is known about the effect."""


class FakeProvider:
    def __init__(self, store_dir, idempotency, down=False):
        self.dir = Path(store_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.idempotency = idempotency
        self.down = down
        self.requests = self.dir / "requests.jsonl"
        self.effects = self.dir / "effects.jsonl"

    def send(self, request_id, idempotency_key, payload):
        if self.down:
            raise ProviderDown(request_id)
        ph = payload_hash(payload)
        _append(self.requests, {"request_id": request_id, "key": idempotency_key, "payload_hash": ph})
        _hook("before_send")
        if self.idempotency and idempotency_key is not None:
            for e in _read(self.effects):
                if e["key"] == idempotency_key:
                    if e["payload_hash"] != ph:
                        raise KeyConflict(idempotency_key)
                    return e["effect_id"]
        effect_id = f"effect-{len(_read(self.effects)) + 1}"
        _append(
            self.effects,
            {"effect_id": effect_id, "request_id": request_id, "key": idempotency_key, "payload_hash": ph},
        )
        _hook("after_effect_before_reply")
        return effect_id

    def reconcile(self, request_id):
        if self.down:
            raise ProviderDown(request_id)
        for e in _read(self.effects):
            if e["request_id"] == request_id:
                return {"status": "found", "effect_id": e["effect_id"]}
        return {"status": "absent", "effect_id": None}


class DurableClient:
    """Reference caller with an append-only, hash-chained attempt journal."""

    def __init__(self, journal_dir, provider, reconcile=True):
        self.dir = Path(journal_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.journal = self.dir / "journal.jsonl"
        self.provider = provider
        self.reconcile_enabled = reconcile

    def events(self):
        return _read(self.journal)

    def _record(self, event, **fields):
        prior = self.events()
        prev = hashlib.sha256(json.dumps(prior[-1], sort_keys=True).encode()).hexdigest() if prior else None
        _append(self.journal, {"seq": len(prior) + 1, "prev": prev, "event": event, **fields})

    def state(self):
        """(last request_id, status, effect_id) from the journal."""
        req, status, effect = None, "none", None
        for e in self.events():
            if e["event"] == "started":
                req, status, effect = e["request_id"], "started", None
            elif e["event"] in ("outcome", "reconciled_found"):
                status, effect = "completed", e["effect_id"]
            elif e["event"] == "reconciliation_required":
                status = "reconciliation_required"
            elif e["event"] == "reconciled_absent":
                status = "absent"
            elif e["event"] == "failed":
                status = "failed"
        return req, status, effect

    def run(self, payload, key):
        req, status, effect = self.state()
        if status == "completed":
            return {"status": "completed", "effect_id": effect, "reused": True}
        if status in ("started", "reconciliation_required"):
            if self.provider.idempotency and key is not None:
                pass  # resend under the same key: the provider dedupes
            elif self.reconcile_enabled:
                if status == "started":
                    self._record("reconciliation_required", request_id=req)
                try:
                    found = self.provider.reconcile(req)
                except ProviderDown:
                    return {"status": "reconciliation_required", "effect_id": None, "reused": False}
                if found["status"] == "found":
                    self._record("reconciled_found", request_id=req, effect_id=found["effect_id"])
                    return {"status": "completed", "effect_id": found["effect_id"], "reused": True}
                self._record("reconciled_absent", request_id=req)
                req = None  # a new explicit attempt
            else:
                req = None  # blind retry: the negative control
        if req is None:
            req = f"req-{len([e for e in self.events() if e['event'] == 'started']) + 1}"
        self._record("started", request_id=req, key=key)
        try:
            eid = self.provider.send(req, key, payload)
        except KeyConflict as e:
            self._record("failed", request_id=req, reason=f"key_conflict:{e}")
            return {"status": "failed", "effect_id": None, "reused": False}
        except ProviderDown:
            return {"status": "reconciliation_required", "effect_id": None, "reused": False}
        self._record("outcome", request_id=req, effect_id=eid)
        return {"status": "completed", "effect_id": eid, "reused": False}


def main():
    ap = argparse.ArgumentParser(description="one durable client operation")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--dir", required=True)
    r.add_argument("--payload", required=True)
    r.add_argument("--key", default=None)
    r.add_argument("--idempotent", action="store_true")
    r.add_argument("--no-reconcile", action="store_true")
    r.add_argument("--provider-down", action="store_true")
    a = ap.parse_args()
    d = Path(a.dir)
    provider = FakeProvider(d / "provider", a.idempotent, down=a.provider_down)
    client = DurableClient(d / "client", provider, reconcile=not a.no_reconcile)
    print(json.dumps(client.run(a.payload, a.key), sort_keys=True))


if __name__ == "__main__":
    sys.exit(main())
