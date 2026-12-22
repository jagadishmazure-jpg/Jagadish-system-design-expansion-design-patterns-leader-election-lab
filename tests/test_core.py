import pytest

from patterns_leader.core import (ClaimCheckStore, Cluster, EventSourcedAccount,
                                  FencedLock, LogicalClock, PatternError,
                                  PriorityQueue, PubSub, ReadModel, SnowflakeIds)


def test_priority_urgent_first():
    q = PriorityQueue()
    q.push("newsletter", 5); q.push("password-reset", 0)
    assert q.pop() == "password-reset"


def test_priority_aging_prevents_starvation():
    q = PriorityQueue(aging_after=1)
    q.push("old-low", 3)
    for i in range(4):
        q.push(f"urgent-{i}", 0)
    order = [q.pop() for _ in range(5)]
    assert order.index("old-low") < 4  # aged up, not last forever


def test_claim_check_roundtrip_and_unknown():
    s = ClaimCheckStore()
    ref = s.put(b"video-bytes")
    assert s.get(ref) == b"video-bytes"
    with pytest.raises(PatternError):
        s.get("claim-999")


def test_pubsub_every_subscriber_gets_copy():
    bus, seen = PubSub(), []
    bus.subscribe("t", lambda e: seen.append(e))
    bus.subscribe("t", lambda e: seen.append(e))
    assert bus.publish("t", {"id": 1}) == 2 and len(seen) == 2
    assert seen[0] is not seen[1]


def test_event_sourcing_replay_and_history():
    a = EventSourcedAccount(snapshot_every=2)
    a.apply("deposit", 1000); a.apply("withdraw", 300); a.apply("withdraw", 200)
    assert a.balance() == 500
    assert a.balance(upto=1) == 1000
    assert a.snapshots == [(2, 700)]


def test_event_sourcing_rejects_overdraw_and_bad_amount():
    a = EventSourcedAccount()
    a.apply("deposit", 50)
    with pytest.raises(PatternError):
        a.apply("withdraw", 51)
    with pytest.raises(PatternError):
        a.apply("deposit", 0)


def test_cqrs_read_model_matches_write_side():
    view = ReadModel()
    view.on_event("a", "deposit", 100); view.on_event("a", "withdraw", 40)
    assert view.total("a") == 60 and view.applied == 2


def test_majority_math_and_odd_nodes():
    assert Cluster(["a", "b", "c", "d", "e"]).majority == 3
    assert Cluster(["a", "b", "c"]).majority == 2
    with pytest.raises(PatternError):
        Cluster(["a", "b", "c", "d"])


def test_minority_partition_cannot_elect():
    c = Cluster(["n1", "n2", "n3", "n4", "n5"])
    assert c.elect("n4", reachable={"n4", "n5"}) is False
    assert c.leader is None
    assert c.elect("n1", reachable={"n1", "n2", "n3"}) is True


def test_two_nodes_can_die_and_cluster_continues():
    c = Cluster(["n1", "n2", "n3", "n4", "n5"])
    c.elect("n1"); c.kill("n1"); c.kill("n2")
    assert c.elect("n3") is True
    assert c.append("entry") is True


def test_append_needs_leader_and_majority():
    c = Cluster(["n1", "n2", "n3"])
    assert c.append("x") is False
    c.elect("n1"); c.kill("n2"); c.kill("n3")
    assert c.append("x") is False  # leader alone is not a majority


def test_fencing_token_rejects_zombie_write():
    lock = FencedLock()
    old = lock.acquire("a", ttl_seconds=5, now=0.0)
    assert lock.acquire("b", ttl_seconds=5, now=1.0) is None  # still held
    new = lock.acquire("b", ttl_seconds=5, now=10.0)
    assert new > old
    assert lock.write(new, "fresh") is True
    assert lock.write(old, "stale") is False
    assert lock.value == "fresh"


def test_snowflake_unique_ordered_across_machines():
    a, b = SnowflakeIds(1), SnowflakeIds(2)
    ids = [a.next_id(now_ms=1_700_000_100_000), b.next_id(now_ms=1_700_000_100_000),
           a.next_id(now_ms=1_700_000_100_001)]
    assert len(set(ids)) == 3
    assert ids[2] > ids[0]


def test_logical_clock_orders_events():
    a, b = LogicalClock(), LogicalClock()
    t1 = a.tick()
    assert b.receive(t1) > t1
