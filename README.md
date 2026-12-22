# System Design Expansion Part 12 - Design Patterns and Leader Election

By Aventure Cloud

Priority queue with aging, claim check, pub-sub, event sourcing with a CQRS read model, majority-vote leader election, fenced locks, snowflake-style IDs and logical clocks for NorthHarvest (fictional).

Fictional data only: NorthHarvest, example names and numbers.
Offline, standard-library-only Python. No API keys, no cloud resources,
nothing deployed. This is a teaching simulation, not production code.

## Run

```bash
PYTHONPATH=src python3 -m patterns_leader   # demo
python3 eval_gate.py              # eval gate (bypass + reject cases)
python3 -m pytest -q              # 14 tests
```

## Demo output (real run)

```text
priority order: ['password-reset', 'invoice-email', 'weekly-newsletter']
claim check: claim-1 payload bytes: 5000
pub-sub delivered to: 2 [('email', 'ord-1'), ('analytics', 'ord-1')]
event-sourced balance: 500 | balance after event 1: 1000 | snapshots: [(2, 700)]
cqrs read model total: 500
majority needed: 3
elect n1 (all reachable): True leader: n1 term: 1
append invoice-run: True log: ['invoice-run-2026-12']
n1 died; elect n2: True leader: n2
minority partition {n4,n5} elects: False
fencing tokens: 1 -> 2 | new write: True | zombie write: False | value: fresh
snowflake ids increasing: [419430428672, 419430428673, 419430428674]
logical clock: 1 6 7
```

## Eval gate output (real run)

```text
PASS split-brain bypass blocked: minority partition cannot elect a leader
PASS zombie write rejected: stale fencing token refused by storage
PASS commit without majority rejected: change does not count
EVAL GATE: PASS
```

## Key ideas

- A pattern is a ready answer to a recurring problem; learn the problem first.
- Majority vote prevents split-brain: a minority partition cannot elect a leader.
- Fencing tokens only increase; storage refuses zombie writes with older tokens.
- Snowflake IDs are generated locally and stay roughly time-sorted.

## Honest limits

- Simulation only: in-memory state, simulated time/latency, no network,
  no database, no deployment.
- Numbers come from the deterministic demo/tests above, not benchmarks.
- 14 self-written regression tests covering the behaviours in
  `tests/test_core.py` and the reject cases in `eval_gate.py`.

## Layout

- `src/patterns_leader/core.py` - implementation
- `src/patterns_leader/__main__.py` - demo (`python -m patterns_leader`)
- `tests/test_core.py` - pytest suite
- `eval_gate.py` - gate script, exits non-zero on any failed check
- `knowledge/notes.md` - short knowledge notes
