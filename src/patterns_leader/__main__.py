from .core import (ClaimCheckStore, Cluster, EventSourcedAccount, FencedLock,
                   LogicalClock, PriorityQueue, PubSub, ReadModel, SnowflakeIds)

# Priority queue with aging: urgent first, low priority still moves.
q = PriorityQueue(aging_after=2)
q.push("weekly-newsletter", priority=5)
q.push("password-reset", priority=0)
q.push("invoice-email", priority=3)
print("priority order:", [q.pop(), q.pop(), q.pop()])

# Claim check: heavy payload stays in storage, message carries a reference.
store = ClaimCheckStore()
ref = store.put(b"x" * 5000)
print("claim check:", ref, "payload bytes:", len(store.get(ref)))

# Pub-sub: one event, every subscriber gets a copy.
bus, seen = PubSub(), []
bus.subscribe("order-placed", lambda e: seen.append(("email", e["id"])))
bus.subscribe("order-placed", lambda e: seen.append(("analytics", e["id"])))
print("pub-sub delivered to:", bus.publish("order-placed", {"id": "ord-1"}), seen)

# Event sourcing + CQRS read model.
acct, view = EventSourcedAccount(snapshot_every=2), ReadModel()
for kind, amount in [("deposit", 1000), ("withdraw", 300), ("withdraw", 200)]:
    acct.apply(kind, amount)
    view.on_event("northharvest-acct", kind, amount)
print("event-sourced balance:", acct.balance(),
      "| balance after event 1:", acct.balance(upto=1),
      "| snapshots:", acct.snapshots)
print("cqrs read model total:", view.total("northharvest-acct"))

# Leader election: 5 nodes, majority is 3.
c = Cluster(["n1", "n2", "n3", "n4", "n5"])
print("majority needed:", c.majority)
print("elect n1 (all reachable):", c.elect("n1"), "leader:", c.leader, "term:", c.term)
print("append invoice-run:", c.append("invoice-run-2026-12"), "log:", c.log)
c.kill("n1")
print("n1 died; elect n2:", c.elect("n2"), "leader:", c.leader)
print("minority partition {n4,n5} elects:", c.elect("n4", reachable={"n4", "n5"}))

# Fencing token: zombie owner with an old token cannot write.
lock = FencedLock()
old = lock.acquire("worker-a", ttl_seconds=5, now=0.0)
new = lock.acquire("worker-b", ttl_seconds=5, now=10.0)  # a's lock expired
print("fencing tokens:", old, "->", new,
      "| new write:", lock.write(new, "fresh"),
      "| zombie write:", lock.write(old, "stale"), "| value:", lock.value)

# Snowflake IDs + logical clock.
ids = SnowflakeIds(machine_id=7)
print("snowflake ids increasing:",
      [ids.next_id(now_ms=1_700_000_100_000) for _ in range(3)])
a, b = LogicalClock(), LogicalClock()
print("logical clock:", a.tick(), b.receive(5), b.tick())
