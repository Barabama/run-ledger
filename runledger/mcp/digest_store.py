"""
Run Ledger 审批 digest 存储 / In-process approval-digest store.

Implements the L1 preview -> L3 write approval protocol of
docs/planning/09-security-and-approval.md section 5:

* ``rl_preview_submit(spec)`` / ``rl_preview_cancel(job_id)`` call
  :meth:`DigestStore.create`, which mints a fresh 128-bit random token
  (32 lowercase hex chars) for each preview and binds it, inside the store,
  to the canonical spec / cluster / action / TTL.
* ``rl_submit(spec, approval_digest)`` calls :meth:`DigestStore.consume`,
  which verifies existence, TTL and spec equality, then **deletes** the
  entry.  A digest is therefore one-time: replaying it is invalid.

Semantics
---------
* A digest binds *"execute action Z on cluster X with spec Y"*.  The token
  value is opaque and freshly minted per preview; the canonical spec,
  cluster and action are stored alongside it and compared on
  :meth:`DigestStore.consume`, so a token is only usable for the exact
  (spec, cluster, action) it was created for.
* Expiry uses ``time.monotonic()`` (immune to wall-clock jumps).  Expired
  entries are treated as absent and swept opportunistically on every
  operation, so they stop counting towards :func:`len` and are eventually
  removed without a background thread.
* All state lives in process memory; it is lost when the MCP server exits.
  That is intentional (digests never leave the process, see 16-mcp-concept-design).

Thread safety
-------------
Every public method acquires ``self._lock``.  Re-hashing (``json.dumps`` of
the spec) happens *before* the lock is taken since it touches no shared state,
keeping the critical section short.

Stdlib only.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Mapping

__all__ = [
    "DEFAULT_TTL_SEC",
    "DigestEntry",
    "DigestStore",
    "compute_digest",
    "get_digest_store",
    "DigestMismatchError",
]

DEFAULT_TTL_SEC = 900.0  # 15 min, per 09-security-and-approval.md section 5

# Length of the digest token string (128 random bits => 32 hex chars).
_DIGEST_BYTES = 16
_DIGEST_LEN = _DIGEST_BYTES * 2


class DigestMismatchError(Exception):
    """提交的 spec/cluster 与 digest 创建时的规格不一致（重算 digest 不同）。

    Note: :meth:`DigestStore.consume` reports mismatches by returning
    ``False``; this exception is only exposed for callers that need to
    distinguish "wrong digest" from "spec changed" (e.g. clearer MCP errors).
    """


@dataclass(frozen=True)
class DigestEntry:
    """A single pending approval digest."""

    spec_json: str
    cluster: str
    action: str
    created_at: float
    ttl_sec: float = DEFAULT_TTL_SEC

    def is_expired(self, now: float) -> bool:
        """Return True if this entry is older than its TTL at monotonic time ``now``."""
        return now - self.created_at > self.ttl_sec


def _canonical_json(spec: Mapping[str, Any]) -> str:
    """Canonical serialisation of a spec: sorted keys, no whitespace.

    ``allow_nan=False`` so a spec that cannot round-trip through JSON raises
    ``ValueError`` at preview time instead of producing a digest that can
    never be reproduced.
    """
    return json.dumps(dict(spec), sort_keys=True, separators=(",", ":"), allow_nan=False)


def compute_digest(spec: Mapping[str, Any]) -> str:
    """Deterministic content fingerprint of ``spec`` (sha256, 32 hex chars).

    This is *not* the approval token returned by :meth:`DigestStore.create`
    (tokens are random per preview); callers that need a stable identifier for
    a spec, such as logging or deduplication, can use this instead.
    """
    payload = _canonical_json(spec).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:_DIGEST_LEN]


class DigestStore:
    """Thread-safe store of one-time approval digests.

    Create one per process (normally via :func:`get_digest_store`); tests may
    instantiate their own.

    Parameters
    ----------
    max_entries:
        Optional hard cap on the number of live entries.  When exceeded, the
        oldest entries are evicted (LRU-by-creation).  ``None`` (default)
        means unbounded.  This guards the MCP server against a client that
        calls ``rl_preview_*`` in a loop and never consumes.
    clock:
        Monotonic clock, injectable for tests.  Defaults to
        :func:`time.monotonic`.
    """

    def __init__(self, max_entries: "int | None" = None, clock: "Any" = None) -> None:
        import warnings
        warnings.warn(
            "DigestStore（进程内内存审批存储）为旧接口，将在 0.2.x 废弃移除；"
            "0.1.0 起审批凭据由 RunService 持久化在 SQLite approval_grants 表中。",
            DeprecationWarning, stacklevel=2,
        )
        if max_entries is not None and max_entries < 0:
            raise ValueError("max_entries must be >= 0 or None")
        self._store: Dict[str, DigestEntry] = {}
        self._lock = threading.Lock()
        self._max_entries = max_entries
        self._clock = clock if clock is not None else time.monotonic

    # ------------------------------------------------------------------ API

    def create(self, spec: dict, cluster: str, action: str, ttl_sec: float = DEFAULT_TTL_SEC) -> str:
        """Register ``spec`` as a pending ``action`` on ``cluster``; return its token.

        Every call mints a **new** random token, even for an identical
        (spec, cluster, action).  Two previews therefore never share a token,
        and re-previewing cannot revive a token that was already consumed.
        The token remains bound to the canonical spec / cluster / action and
        expires after ``ttl_sec``.
        """
        if ttl_sec <= 0:
            raise ValueError("ttl_sec must be positive")
        if not cluster:
            raise ValueError("cluster must be a non-empty string")
        if not action:
            raise ValueError("action must be a non-empty string")

        spec_json = _canonical_json(spec)
        entry = DigestEntry(
            spec_json=spec_json,
            cluster=cluster,
            action=action,
            created_at=self._clock(),
            ttl_sec=float(ttl_sec),
        )

        with self._lock:
            self._purge_expired_locked()
            digest = secrets.token_hex(_DIGEST_BYTES)
            # 128 random bits make a collision astronomically unlikely, but
            # never overwrite a live approval if one somehow occurs.
            while digest in self._store:
                digest = secrets.token_hex(_DIGEST_BYTES)
            self._store[digest] = entry
            if self._max_entries is not None:
                self._enforce_cap_locked()
        return digest

    def consume(self, digest: str, spec: dict, cluster: str, action: str) -> bool:
        """Validate and consume ``digest``.

        Returns ``True`` and deletes the entry only when the digest exists,
        is not expired, and matches ``spec`` / ``cluster`` / ``action``.
        On any failure returns ``False`` and leaves the entry untouched (so a
        typo in the spec does not burn the approval).
        """
        if not isinstance(digest, str):
            return False
        if not cluster or not action:
            return False
        try:
            spec_json = _canonical_json(spec)
        except (TypeError, ValueError):
            return False

        now = self._clock()
        with self._lock:
            entry = self._store.get(digest)
            if entry is None or entry.is_expired(now):
                # Expired entries are treated as absent; sweep them.
                self._purge_expired_locked(now)
                return False
            if (
                entry.spec_json != spec_json
                or entry.cluster != cluster
                or entry.action != action
            ):
                return False
            del self._store[digest]
            return True

    def peek(self, digest: str) -> "DigestEntry | None":
        """Return the live entry for ``digest`` without consuming it (for audit/debug)."""
        now = self._clock()
        with self._lock:
            entry = self._store.get(digest)
            if entry is None or entry.is_expired(now):
                return None
            return entry

    def expire_all(self) -> int:
        """Remove every expired entry; return how many were removed."""
        now = self._clock()
        with self._lock:
            return self._purge_expired_locked(now)

    def clear(self) -> None:
        """Drop all entries (used by tests and on server shutdown)."""
        with self._lock:
            self._store.clear()

    def __len__(self) -> int:
        """Number of non-expired entries."""
        now = self._clock()
        with self._lock:
            return sum(1 for entry in self._store.values() if not entry.is_expired(now))

    def __contains__(self, digest: object) -> bool:
        if not isinstance(digest, str):
            return False
        return self.peek(digest) is not None

    # ------------------------------------------------------------ internals

    def _purge_expired_locked(self, now: "float | None" = None) -> int:
        """Remove expired entries.  Caller must hold ``self._lock``."""
        if now is None:
            now = self._clock()
        dead = [d for d, entry in self._store.items() if entry.is_expired(now)]
        for d in dead:
            del self._store[d]
        return len(dead)

    def _enforce_cap_locked(self) -> None:
        """Evict oldest entries beyond ``max_entries``.  Caller must hold ``self._lock``."""
        if self._max_entries is None:
            return
        excess = len(self._store) - self._max_entries
        if excess <= 0:
            return
        oldest = sorted(self._store.items(), key=lambda kv: kv[1].created_at)[:excess]
        for d, _ in oldest:
            del self._store[d]


# ------------------------------------------------------------------ singleton

_singleton: "DigestStore | None" = None
_singleton_lock = threading.Lock()


def get_digest_store() -> DigestStore:
    """Return the process-wide :class:`DigestStore` (created once, lazily)."""
    global _singleton
    if _singleton is None:
        with _singleton_lock:
            if _singleton is None:
                _singleton = DigestStore()
    return _singleton
