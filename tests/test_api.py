from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

import app.main as main
from app.service import RoutingService


class FakeClock:
    """Deterministic monotonic clock shared by the service and the tests."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture()
def client(monkeypatch):
    """Fresh app state per test; outbound forwarding is stubbed (no network)."""
    clock = FakeClock()
    monkeypatch.setattr(
        main,
        "service",
        RoutingService(warmup_seconds=6.0, interval_seconds=2.0, clock=clock),
    )
    main.service.reset()
    calls: list[str] = []

    def fake_forward_get(address: str, path: str, timeout: float) -> dict:
        calls.append(address)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", fake_forward_get)
    with TestClient(main.app) as test_client:
        test_client.calls = calls
        test_client.clock = clock
        yield test_client
    main.service.reset()


A = "http://backend-a:9000"
B = "http://backend-b:9000"


def upsert(name: str, *endpoints: tuple[str, bool]) -> dict:
    return {
        "kind": "upsert",
        "slice_name": name,
        "endpoints": [{"address": a, "ready": r} for a, r in endpoints],
    }


def delete(name: str) -> dict:
    return {"kind": "delete", "slice_name": name, "endpoints": []}


def seed(client, *events: dict) -> dict:
    session = client.post("/subscription").json()
    response = client.post(
        f"/subscription/{session['session_id']}/events", json={"events": list(events)}
    )
    assert response.status_code == 200, response.text
    return session


def ready(client) -> list[str]:
    return client.get("/status").json()["ready_addresses"]


def test_same_address_in_two_ready_slices_counts_once(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))

    assert ready(client) == [A, B]
    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]

    # Spacing polls by >= the warm-up interval keeps plain round robin.
    hits = []
    for _ in range(6):
        hits.append(client.get("/").json()["selected"])
        client.clock.advance(2.0)
    assert hits == [A, B, A, B, A, B]


def test_ready_in_any_slice_keeps_address_serving(client):
    seed(client, upsert("old", (A, True), (B, True)), upsert("new", (A, False)))

    assert ready(client) == [A, B]

    # When the last ready slice drops A, it disappears from rotation.
    session = client.post("/subscription").json()  # conflict: still active
    assert session["detail"]
    status = client.get("/status").json()["active_subscription"]
    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [upsert("old", (A, True))]},
    )
    assert ready(client) == [A]

    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [delete("old")]},
    )
    assert ready(client) == []


def test_no_ready_address_returns_503(client):
    seed(client, upsert("s1", (A, False), (B, False)))

    response = client.get("/")
    assert response.status_code == 503
    assert response.json()["code"] == "no_ready_endpoint"
    assert client.get("/status").json()["counters"]["forward_no_ready"] == 1


def test_forward_returns_selected_backend(client):
    seed(client, upsert("s1", (A, True), (B, True)))

    first = client.get("/").json()
    second = client.get("/").json()

    assert first["selected"] == A
    assert first["rotation_index"] == 0
    assert first["warming"] is True
    assert first["upstream"] == {"backend": A}
    assert second["selected"] == B
    assert client.calls == [A, B]


def test_incremental_upsert_and_delete(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s1"), upsert("s2", (B, True), (A, True))]},
    )
    # Ordering is deterministic by slice name then document order, so the
    # replacement slice s2 yields B before A.
    assert ready(client) == [B, A]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s2")]},
    )
    assert ready(client) == []
    assert client.get("/").status_code == 503


def test_relist_keeps_old_table_until_all_batches_arrive(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    start = client.post("/resync", json={"total_batches": 3, "note": "drill"})
    assert start.status_code == 201
    resync_id = start.json()["resync_id"]

    # Out-of-order batches: index 2 first.
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 2,
            "slices": [{"name": "new-c", "endpoints": [{"address": B, "ready": True}]}],
        },
    )
    body = response.json()
    assert body["complete"] is False
    assert body["missing_batches"] == [0, 1]
    assert ready(client) == [A]  # still forwarding on the old table

    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "new-a", "endpoints": [{"address": A, "ready": True}]}],
        },
    )
    assert ready(client) == [A]

    final = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": []},
    ).json()
    assert final["complete"] is True
    assert final["missing_batches"] == []
    assert final["ready_addresses"] == [A, B]
    assert ready(client) == [A, B]
    # All batches are one generation change, not three.
    redispatched = client.get("/status").json()
    assert redispatched["pending_resync"] is None
    assert redispatched["counters"]["resync_committed"] == 1


def test_relist_replaces_table_completely(client):
    seed(client, upsert("old", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 1}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "only", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    assert ready(client) == [B]


def test_late_events_from_disconnected_subscription_are_rejected(client):
    session = seed(client, upsert("s1", (A, True)))
    session_id = session["session_id"]
    client.delete(f"/subscription/{session_id}")

    late = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert late.status_code == 409
    assert ready(client) == [A]  # unaffected
    assert client.get("/").json()["selected"] == A


def test_incremental_events_are_rejected_while_relist_pending(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]

    # A stale subscription id from before the disconnect is still refused.
    stale = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert stale.status_code == 409

    # Starting a new subscription while staging is also refused.
    assert client.post("/subscription").status_code == 409

    # Aborting keeps the old table.
    abort = client.delete(f"/resync/{resync_id}")
    assert abort.json()["status"] == "aborted"
    assert ready(client) == [A]


def test_duplicate_slice_across_batches_is_rejected(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 0, "slices": [{"name": "dup", "endpoints": []}]},
    )
    clash = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": [{"name": "dup", "endpoints": []}]},
    )
    assert clash.status_code == 409


def test_batch_index_out_of_range_is_400(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 2, "slices": []},
    )
    assert response.status_code == 400


def test_unknown_ids_are_404(client):
    assert (
        client.post("/resync/nope/batches", json={"batch_index": 0, "slices": []}).status_code
        == 404
    )
    assert client.delete("/subscription/nope").status_code == 404
    assert client.delete("/resync/nope").status_code == 404


def test_validation_rejects_bad_input(client):
    # Same address twice in one slice.
    bad_slice = client.post(
        "/subscription",
    )
    assert bad_slice.status_code == 201
    session_id = bad_slice.json()["session_id"]
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True), (A, True))]},
    )
    assert response.status_code == 422

    # Unsupported scheme.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={
            "events": [
                {
                    "kind": "upsert",
                    "slice_name": "s1",
                    "endpoints": [{"address": "ftp://x", "ready": True}],
                }
            ]
        },
    )
    assert response.status_code == 422

    # delete with endpoints.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [{"kind": "delete", "slice_name": "s1", "endpoints": [{"address": A}]}]},
    )
    assert response.status_code == 422


def test_atomic_swap_never_serves_partial_table(client):
    """Hammer selection while a multi-batch re-list commits.

    Every observed selection must be one of the complete old or new tables --
    never a mixture -- and a 503 only when the current table is legitimately
    empty.
    """
    seed(client, upsert("old", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "n1", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    observed: list[str] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            status = client.get("/status").json()
            observed.append(tuple(status["ready_addresses"]))

    thread = threading.Thread(target=reader)
    thread.start()
    try:
        client.post(f"/resync/{resync_id}/batches", json={"batch_index": 1, "slices": []})
    finally:
        stop.set()
        thread.join()

    assert all(table in {(), (A,), (B,)} for table in observed)


def test_status_reports_sources_and_counters(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))
    client.get("/")
    client.get("/")

    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]
    assert status["counters"]["forward_ok"] == 2
    assert status["selections"] == {A: 1, B: 1}
    assert status["recent_events"][0]["kind"] == "table_committed"

    warmup = status["warmup"]
    assert warmup["warmup_seconds"] == 6.0
    assert warmup["interval_seconds"] == 2.0
    assert set(warmup["addresses"]) == {A, B}
    # Both addresses were picked once in the same instant, so both are now
    # waiting out their 2 s warm-up spacing.
    for address in (A, B):
        view = warmup["addresses"][address]
        assert view["warming"] is True
        assert view["selectable_now"] is False
        assert view["last_selected_seconds_ago"] == 0.0
        assert 1.99 <= view["retry_after_seconds"] <= 2.0


def test_reset_clears_state(client):
    seed(client, upsert("s1", (A, True)))
    response = client.post("/admin/reset")
    assert response.status_code == 200
    assert ready(client) == []
    assert client.get("/status").json()["active_subscription"] is None


# ------------------------------------------------------------- warm-up rules


def _warmup(client, address: str) -> dict:
    return client.get("/status").json()["warmup"]["addresses"][address]


def test_newly_ready_address_takes_one_immediate_pick(client):
    seed(client, upsert("s1", (A, True)))

    first = client.get("/")
    assert first.status_code == 200
    assert first.json()["selected"] == A
    assert first.json()["warming"] is True
    # Still inside the window, but the immediate pick is spent.
    assert _warmup(client, A)["warming"] is True
    assert _warmup(client, A)["selectable_now"] is False


def test_second_pick_waits_for_the_shared_interval(client):
    seed(client, upsert("s1", (A, True)))
    assert client.get("/").json()["selected"] == A

    blocked = client.get("/")
    assert blocked.status_code == 503
    body = blocked.json()
    assert body["code"] == "all_warming"
    assert blocked.headers["retry-after"] == "2"
    assert 1.99 <= body["retry_after_seconds"] <= 2.0

    client.clock.advance(1.9)
    assert client.get("/").status_code == 503  # still inside the 2 s gap

    client.clock.advance(0.2)  # 2.1 s elapsed since the pick
    allowed = client.get("/")
    assert allowed.status_code == 200
    assert allowed.json()["selected"] == A


def test_warmup_503_reports_earliest_retry_when_addresses_differ(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    # Picks A (t=0). Next scan: A cooling (retry 2.0), B never picked -> B.
    assert client.get("/").json()["selected"] == A
    client.clock.advance(0.5)
    assert client.get("/").json()["selected"] == B  # B's one immediate pick
    # Now A waits 1.5 s more, B waits 2.0 s; earliest is A.
    response = client.get("/")
    assert response.status_code == 503
    assert response.json()["code"] == "all_warming"
    assert 1.49 <= response.json()["retry_after_seconds"] <= 1.5
    assert response.headers["retry-after"] == "2"


def test_concurrent_requests_share_one_interval_budget(client):
    seed(client, upsert("s1", (A, True)))

    results: list[int] = []

    def hit() -> None:
        results.append(client.get("/").status_code)

    threads = [threading.Thread(target=hit) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results.count(200) == 1  # only the single immediate pick
    assert results.count(503) == 7
    assert client.get("/status").json()["counters"]["forward_warming"] == 7


def test_address_returns_to_plain_round_robin_after_window(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    client.get("/")  # A
    client.get("/")  # B (B's immediate pick)
    client.clock.advance(6.1)  # both fully warm

    hits = [client.get("/").json()["selected"] for _ in range(4)]
    assert hits == [A, B, A, B]
    assert _warmup(client, A)["warming"] is False
    assert _warmup(client, A)["selectable_now"] is True
    assert _warmup(client, A)["warmup_remaining_seconds"] == 0.0


def test_reshard_keeps_warmup_for_continuously_ready_address(client):
    seed(client, upsert("s1", (A, True)))
    assert client.get("/").json()["selected"] == A  # A's immediate pick spent
    client.clock.advance(1.0)
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    # A stays ready while the slice is reshaped (and a new slice B appears).
    client.post(
        f"/subscription/{session_id}/events",
        json={
            "events": [
                upsert("s1", (A, True)),
                upsert("s2", (B, True)),
            ]
        },
    )

    # A keeps cooling; the freshly ready B gets the immediate pick instead.
    response = client.get("/")
    assert response.json()["selected"] == B
    assert _warmup(client, A)["selectable_now"] is False
    assert _warmup(client, B)["warming"] is True

    client.clock.advance(1.1)  # 2.1 s after A's only pick
    assert client.get("/").json()["selected"] == A


def test_full_relist_keeps_warmup_for_addresses_ready_before_and_after(client):
    seed(client, upsert("old", (A, True), (B, True)))
    assert client.get("/").json()["selected"] == A
    client.clock.advance(1.0)
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 1}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [
                {"name": "new-a", "endpoints": [{"address": A, "ready": True}]},
                {"name": "new-b", "endpoints": [{"address": B, "ready": True}]},
            ],
        },
    )

    # A already spent its immediate pick before the re-list and is still cooling.
    assert _warmup(client, A)["warming"] is True
    assert _warmup(client, A)["selectable_now"] is False
    # B never lost readiness either, so its state carries over as well.
    assert _warmup(client, B)["selectable_now"] is True
    assert client.get("/").json()["selected"] == B


def test_address_that_lost_readiness_warms_again_without_requests(client):
    seed(client, upsert("s1", (A, True)))
    assert client.get("/").json()["selected"] == A  # spend A's immediate pick
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    # A drops readiness; time passes with no request touching it.
    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, False))]},
    )
    assert A not in client.get("/status").json()["warmup"]["addresses"]
    client.clock.advance(10.0)

    # A becomes ready again: warm-up restarts at commit time, one free pick.
    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True))]},
    )
    view = _warmup(client, A)
    assert view["warming"] is True
    assert view["warmup_elapsed_seconds"] == 0.0
    assert view["selectable_now"] is True
    assert client.get("/").status_code == 200  # immediate pick allowed
    assert client.get("/").status_code == 503  # gap now applies again


def test_not_ready_addresses_are_skipped_and_do_not_serve(client):
    seed(client, upsert("s1", (A, False), (B, True)))
    assert ready(client) == [B]
    assert client.get("/").json()["selected"] == B


def test_cursor_keeps_cooling_address_next_in_rotation(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    assert client.get("/").json()["selected"] == A  # cursor -> B
    client.clock.advance(0.1)
    # A is cooling; B still has its free immediate pick, so B is chosen and
    # the cursor lands on A for the next rotation.
    assert client.get("/").json()["selected"] == B
    client.clock.advance(2.0)  # 2.1 s after each pick: both selectable
    assert client.get("/").json()["selected"] == A
    client.clock.advance(2.0)
    assert client.get("/").json()["selected"] == B


def test_no_ready_still_uses_no_ready_code_and_counter(client):
    seed(client, upsert("s1", (A, False)))
    response = client.get("/")
    assert response.status_code == 503
    assert response.json()["code"] == "no_ready_endpoint"
    assert "retry_after_seconds" not in response.json()
    counters = client.get("/status").json()["counters"]
    assert counters["forward_no_ready"] == 1
    assert counters["forward_warming"] == 0


def test_admin_reset_restarts_warmup_state(client):
    seed(client, upsert("s1", (A, True)))
    client.get("/")
    client.post(
        "/admin/reset",
        json={
            "slices": [
                {
                    "name": "fresh",
                    "endpoints": [{"address": A, "ready": True}],
                }
            ]
        },
    )
    view = _warmup(client, A)
    assert view["warming"] is True
    assert view["last_selected_seconds_ago"] is None
    assert client.get("/").status_code == 200


def test_warming_flag_flips_after_window_within_one_selection(client):
    seed(client, upsert("s1", (A, True)))
    assert client.get("/").json()["warming"] is True
    client.clock.advance(2.1)
    assert client.get("/").json()["warming"] is True  # still inside 6 s window
    client.clock.advance(4.0)
    response = client.get("/")
    assert response.status_code == 200
    assert response.json()["warming"] is False


def test_no_op_event_does_not_restart_warmup(client):
    seed(client, upsert("s1", (A, True)))
    assert client.get("/").json()["selected"] == A
    client.clock.advance(3.0)
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    # Re-uploading the identical slice changes nothing, so no new generation
    # and the warm-up timer keeps running from the original readiness time.
    before = client.get("/status").json()
    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True))]},
    )
    after = client.get("/status").json()
    assert after["generation"] == before["generation"]
    assert after["warmup"]["addresses"][A]["warmup_elapsed_seconds"] >= 3.0


def test_warmup_reconciles_when_ready_set_shrinks_and_grows(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    client.get("/")  # A free pick
    client.get("/")  # B free pick
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    # Table shrinks to A only: B's entry is dropped eagerly at commit time.
    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True))]},
    )
    status = client.get("/status").json()
    assert set(status["warmup"]["addresses"]) == {A}

    # B comes back: it gets a brand new entry and a fresh free pick.
    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True), (B, True))]},
    )
    status = client.get("/status").json()
    assert status["warmup"]["addresses"][B]["last_selected_seconds_ago"] is None
    assert status["warmup"]["addresses"][B]["selectable_now"] is True


def test_tracker_rejects_invalid_warmup_configuration():
    from app.warmup import WarmupTracker

    with pytest.raises(ValueError, match="warmup_seconds"):
        WarmupTracker(warmup_seconds=0, interval_seconds=1)
    with pytest.raises(ValueError, match="interval_seconds"):
        WarmupTracker(warmup_seconds=6, interval_seconds=0)
    with pytest.raises(ValueError, match="interval"):
        WarmupTracker(warmup_seconds=1, interval_seconds=2)


def test_forward_warming_counter_increments_per_blocked_poll(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    client.get("/")
    client.get("/")
    for _ in range(3):
        assert client.get("/").status_code == 503
    assert client.get("/status").json()["counters"]["forward_warming"] == 3
    # forward_ok counts only the two successful forwards, not the 503s.
    assert client.get("/status").json()["counters"]["forward_ok"] == 2


def test_retry_after_uses_smallest_wait_under_concurrency(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    assert client.get("/").json()["selected"] == A
    client.clock.advance(1.0)
    assert client.get("/").json()["selected"] == B
    client.clock.advance(0.5)  # A: 1.5 s since pick (0.5 left); B: 0.5 s (1.5 left)
    response = client.get("/")
    assert response.status_code == 503
    # A's remaining gap is the smallest, so retry points at A.
    assert 0.49 <= response.json()["retry_after_seconds"] <= 0.5
    assert response.headers["retry-after"] == "1"  # ceil(0.5)
