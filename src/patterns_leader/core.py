"""Design patterns + leader election, offline teaching simulation.

Stdlib only. Fictional data (NorthHarvest). Nothing deployed.
"""
from __future__ import annotations

import heapq
import itertools
import time
from dataclasses import dataclass, field


class PatternError(Exception):
    pass


# --- Messaging patterns -------------------------------------------------

@dataclass(order=True)
class _Item:
    sort_key: tuple
    seq: int
    payload: dict = field(compare=False)


class PriorityQueue:
    """Urgent work first, with aging so low priority never starves.

    Effective priority improves by 1 every `aging_after` pops it waits.
    Lower number = more urgent.
    """

    def __init__(self, aging_after: int = 3):
        self._heap: list[_Item] = []
        self._seq = itertools.count()
        self._pops = 0
        self.aging_after = aging_after

    def push(self, name: str, priority: int) -> None:
        seq = next(self._seq)
        heapq.heappush(self._heap, _Item((priority, seq), seq,
                                         {"name": name, "priority": priority,
                                          "enqueued_at_pop": self._pops}))

    def pop(self) -> str:
        if not self._heap:
            raise PatternError("queue empty")
        # Re-score with aging, then take the best.
        def effective(item: _Item) -> tuple:
            waited = self._pops - item.payload["enqueued_at_pop"]
            bonus = waited // self.aging_after
            # Aging lifts waiting work toward the front, never past urgent (0).
            effective = max(0, item.payload["priority"] - bonus)
            return (effective, item.seq)
        best = min(self._heap, key=effective)
        self._heap.remove(best)
        heapq.heapify(self._heap)
        self._pops += 1
        return best.payload["name"]

    def __len__(self) -> int:
        return len(self._heap)


class ClaimCheckStore:
    """Heavy payload in object storage; queue carries only a reference."""

    def __init__(self):
        self._blobs: dict[str, bytes] = {}
        self._n = itertools.count(1)

    def put(self, blob: bytes) -> str:
        ref = f"claim-{next(self._n)}"
        self._blobs[ref] = blob
        return ref

    def get(self, ref: str) -> bytes:
        if ref not in self._blobs:
            raise PatternError(f"unknown claim check {ref}")
        return self._blobs[ref]


class PubSub:
    """One event, every subscriber gets its own copy."""

    def __init__(self):
        self._subs: dict[str, list] = {}

    def subscribe(self, topic: str, handler) -> None:
        self._subs.setdefault(topic, []).append(handler)

    def publish(self, topic: str, event: dict) -> int:
        handlers = self._subs.get(topic, [])
        for h in handlers:
            h(dict(event))  # own copy per subscriber
        return len(handlers)


# --- Data patterns: event sourcing + CQRS read model --------------------

class EventSourcedAccount:
    """Store every change; balance is the replayed result. Snapshots speed replay."""

    def __init__(self, snapshot_every: int = 3):
        self.events: list[tuple[str, int]] = []
        self.snapshots: list[tuple[int, int]] = []  # (event_index, balance)
        self.snapshot_every = snapshot_every

    def apply(self, kind: str, amount: int) -> int:
        if kind not in ("deposit", "withdraw"):
            raise PatternError(f"bad event {kind}")
        if amount <= 0:
            raise PatternError("amount must be positive")
        if kind == "withdraw" and amount > self.balance():
            raise PatternError("insufficient funds")
        self.events.append((kind, amount))
        bal = self.balance()
        if len(self.events) % self.snapshot_every == 0:
            self.snapshots.append((len(self.events), bal))
        return bal

    def balance(self, upto: int | None = None) -> int:
        events = self.events if upto is None else self.events[:upto]
        start, bal = 0, 0
        for idx, snap_bal in self.snapshots:
            if idx <= len(events):
                start, bal = idx, snap_bal
        for kind, amount in events[start:]:
            bal += amount if kind == "deposit" else -amount
        return bal


class ReadModel:
    """CQRS read side: a fast, denormalised view fed from write-side events."""

    def __init__(self):
        self.totals: dict[str, int] = {}
        self.applied = 0

    def on_event(self, account: str, kind: str, amount: int) -> None:
        delta = amount if kind == "deposit" else -amount
        self.totals[account] = self.totals.get(account, 0) + delta
        self.applied += 1

    def total(self, account: str) -> int:
        return self.totals.get(account, 0)


# --- Leader election / consensus ----------------------------------------

class Cluster:
    """Majority-vote leader election over N nodes (Raft-style, simplified).

    A candidate needs floor(N/2)+1 votes. A network partition that holds
    only a minority can never elect a leader, which prevents split-brain.
    """

    def __init__(self, nodes: list[str]):
        if len(nodes) % 2 == 0:
            raise PatternError("use an odd number of nodes")
        self.nodes = list(nodes)
        self.alive = set(nodes)
        self.leader: str | None = None
        self.term = 0
        self.log: list[str] = []          # committed entries
        self._saved: dict[str, list[str]] = {n: [] for n in nodes}

    @property
    def majority(self) -> int:
        return len(self.nodes) // 2 + 1

    def kill(self, node: str) -> None:
        self.alive.discard(node)
        if self.leader == node:
            self.leader = None

    def elect(self, candidate: str, reachable: set[str] | None = None) -> bool:
        """Candidate asks reachable alive nodes for votes in a new term."""
        voters = (reachable if reachable is not None else set(self.alive)) & self.alive
        if candidate not in voters:
            return False
        votes = len(voters)  # simplified: every reachable node votes yes
        if votes < self.majority:
            return False          # minority partition: must wait, no leader
        self.term += 1
        self.leader = candidate
        return True

    def append(self, entry: str) -> bool:
        """A change counts only once a majority has saved it."""
        if self.leader is None or self.leader not in self.alive:
            return False
        saved_by = [n for n in self.alive]
        if len(saved_by) < self.majority:
            return False
        for n in saved_by:
            self._saved[n].append(entry)
        self.log.append(entry)
        return True


class FencedLock:
    """Distributed lock with a fencing token that only ever increases.

    Storage refuses writes carrying an older token, so a paused ('zombie')
    former owner cannot overwrite newer work after its lock expired.
    """

    def __init__(self):
        self._token = 0
        self._owner: str | None = None
        self._expires_at = 0.0
        self.value: str | None = None
        self._last_write_token = 0

    def acquire(self, owner: str, ttl_seconds: float, now: float | None = None) -> int | None:
        now = time.monotonic() if now is None else now
        if self._owner is not None and now < self._expires_at and self._owner != owner:
            return None
        self._token += 1
        self._owner = owner
        self._expires_at = now + ttl_seconds
        return self._token

    def write(self, token: int, value: str) -> bool:
        if token < self._last_write_token:
            return False  # stale zombie write refused
        self._last_write_token = token
        self.value = value
        return True


# --- IDs and clocks ------------------------------------------------------

class SnowflakeIds:
    """Time-ordered unique IDs generated locally: time | machine | counter."""

    def __init__(self, machine_id: int, epoch_ms: int = 1_700_000_000_000):
        if not 0 <= machine_id < 1024:
            raise PatternError("machine_id must fit 10 bits")
        self.machine_id = machine_id
        self.epoch_ms = epoch_ms
        self._last_ms = -1
        self._counter = 0

    def next_id(self, now_ms: int | None = None) -> int:
        now_ms = int(time.time() * 1000) if now_ms is None else now_ms
        if now_ms == self._last_ms:
            self._counter += 1
            if self._counter >= 4096:
                raise PatternError("counter exhausted for this millisecond")
        else:
            self._last_ms = now_ms
            self._counter = 0
        return ((now_ms - self.epoch_ms) << 22) | (self.machine_id << 12) | self._counter


class LogicalClock:
    """Lamport clock: counters that travel with messages prove order."""

    def __init__(self):
        self.t = 0

    def tick(self) -> int:
        self.t += 1
        return self.t

    def receive(self, other_t: int) -> int:
        self.t = max(self.t, other_t) + 1
        return self.t
