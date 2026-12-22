import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent / "src"))

from patterns_leader.core import Cluster, FencedLock

# Bypass attempt: a minority partition tries to elect its own leader
# (split-brain). It must be refused.
c = Cluster(["n1", "n2", "n3", "n4", "n5"])
assert c.elect("n1", reachable={"n1", "n2", "n3"}) is True
assert c.elect("n4", reachable={"n4", "n5"}) is False
assert c.leader == "n1"
print("PASS split-brain bypass blocked: minority partition cannot elect a leader")

# Reject case: a paused former lock owner (zombie) writes with a stale
# fencing token after a new owner took over. Storage must refuse it.
lock = FencedLock()
old = lock.acquire("worker-a", ttl_seconds=5, now=0.0)
new = lock.acquire("worker-b", ttl_seconds=5, now=10.0)
assert lock.write(new, "fresh") is True
assert lock.write(old, "stale") is False
assert lock.value == "fresh"
print("PASS zombie write rejected: stale fencing token refused by storage")

# Reject case: leader alone (no majority) cannot commit a change.
c2 = Cluster(["n1", "n2", "n3"])
c2.elect("n1")
c2.kill("n2"); c2.kill("n3")
assert c2.append("invoice-run") is False and c2.log == []
print("PASS commit without majority rejected: change does not count")
print("EVAL GATE: PASS")
