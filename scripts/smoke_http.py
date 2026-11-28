#!/usr/bin/env python3
"""HTTP smoke trial for dual-node start and post-failure resume.

Start the server first, for example:
    TICK_SECONDS=0 SCHEDULER_BACKGROUND=0 \
    SAVE_DELAY_TICKS=1 STEPS_PER_TICK=1 \
    PYTHONPATH=. python app.py

Then run:
    python scripts/smoke_http.py
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import time
import urllib.request

BASE = os.environ.get("TRIAL_BASE", "http://127.0.0.1:5000")


def request(method: str, path: str, payload=None):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        BASE + path, data=data, headers=headers, method=method
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode())


def wait_ready() -> None:
    last = None
    for _ in range(50):
        try:
            request("GET", "/healthz")
            return
        except Exception as exc:  # noqa: BLE001 - retry until server starts
            last = exc
            time.sleep(0.1)
    raise RuntimeError(f"server not ready at {BASE}: {last}")


def job(state, job_id):
    return next(j for j in state["jobs"] if j["id"] == job_id)


def node(state, node_id):
    return next(n for n in state["nodes"] if n["id"] == node_id)


def main() -> None:
    wait_ready()
    request("POST", "/api/reset", {})

    # Both nodes run pausable singles. The dual must wait for both acks.
    a = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    b = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 2})
    dual = request("POST", "/api/jobs", {"kind": "dual", "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 1})
    state = request("GET", "/api/state")["state"]

    assert job(state, dual)["status"] == "running"
    assert all(node(state, n)["state"] == "dual" for n in ("node-1", "node-2"))
    assert job(state, a)["status"] == "paused"
    assert job(state, b)["status"] == "paused"
    print("dual start OK:", dual, "checkpoints:", job(state, a)["checkpoint_step"])

    request("POST", f"/api/jobs/{dual}/end", {})
    state = request("GET", "/api/state")["state"]
    assert job(state, a)["status"] == "running"
    assert job(state, b)["status"] == "running"
    print("resume after dual end OK:", job(state, a)["step"], job(state, b)["step"])

    # Node-2 fails to save. Dual startup fails; A resumes from checkpoint and B
    # never stopped, so both advance on the next tick.
    request("POST", "/api/reset", {})
    a = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    b = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 2})
    request("POST", "/api/nodes/node-2/fail-save", {"enabled": True})
    dual = request("POST", "/api/jobs", {"kind": "dual", "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 1})
    state = request("GET", "/api/state")["state"]

    assert job(state, dual)["status"] == "start_failed"
    assert "node-2" in job(state, dual)["error"]
    assert job(state, a)["status"] == "running"
    assert job(state, b)["status"] == "running"
    assert job(state, a)["step"] == job(state, b)["step"] == 3
    request("POST", "/api/tick", {"count": 1})
    state = request("GET", "/api/state")["state"]
    assert job(state, a)["step"] == job(state, b)["step"] == 4
    print("save-failure resume OK:", job(state, dual)["error"], "next steps:", job(state, a)["step"])

    # A withheld old receipt must be rejected after failure-driven fencing.
    request("POST", "/api/reset", {})
    a = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    b = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 1})
    request("POST", "/api/nodes/node-1/hold", {"hold": True})
    request("POST", "/api/nodes/node-2/fail-save", {"enabled": True})
    dual = request("POST", "/api/jobs", {"kind": "dual", "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 1})
    state = request("GET", "/api/state")["state"]
    held = [r for r in state["receipts"] if r["status"] == "held" and r["node_id"] == "node-1"]
    assert len(held) == 1
    released = request("POST", f"/api/receipts/{held[0]['id']}/release", {})["receipt"]
    state = request("GET", "/api/state")["state"]
    assert released["status"] == "stale"
    assert node(state, "node-1")["job_id"] == a
    assert node(state, "node-1")["state"] == "running"
    print("stale receipt fence OK:", held[0]["id"], released["handling"])

    # ------------------------------------------------------------------
    # Compute settlement: held receipts still meter, concurrent billing never
    # double claims a node-tick, and a failed write stays settleable.
    # ------------------------------------------------------------------
    request("POST", "/api/reset", {})
    # Two pausable singles run for three ticks: 2 nodes x 3 ticks = 6 node-ticks.
    a = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    b = request("POST", "/api/jobs", {"kind": "single", "pausable": True, "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 3})
    state = request("GET", "/api/state")["state"]
    assert state["settlement"]["open_node_ticks"] == 6
    base_tick = state["tick"]

    # Withhold node-1 receipts and drive a checkpoint. While the receipt is
    # withheld the scheduler never receives it: the dual cannot start and the
    # node stays checkpointing (its process has stopped computing, so no new
    # node-ticks accrue).
    request("POST", "/api/nodes/node-1/hold", {"hold": True})
    dual = request("POST", "/api/jobs", {"kind": "dual", "target_steps": 0})["job"]["id"]
    request("POST", "/api/tick", {"count": 1})  # node-1 saves; receipt is held
    state = request("GET", "/api/state")["state"]
    held = [r for r in state["receipts"] if r["status"] == "held"]
    assert held, "expected a held checkpoint receipt"
    assert node(state, "node-1")["state"] == "checkpointing"
    assert job(state, dual)["status"] in {"queued", "preparing"}
    held_ticks = state["settlement"]["open_node_ticks"]
    request("POST", "/api/tick", {"count": 2})  # node-1 process stays stopped
    state = request("GET", "/api/state")["state"]
    assert state["settlement"]["open_node_ticks"] == held_ticks, "停算待回执期间不应计节点拍"
    print("held-receipt metering OK: open node-ticks hold at", held_ticks, "while receipt withheld")

    # Releasing the receipt applies it: node-1 is reclaimed (stopped, reserved
    # for the dual), which still accrues nothing; the dual then starts. End it.
    request("POST", f"/api/receipts/{held[0]['id']}/release", {})
    state = request("GET", "/api/state")["state"]
    assert job(state, dual)["status"] == "running"
    assert node(state, "node-1")["state"] == "dual"
    request("POST", f"/api/jobs/{dual}/end", {})
    state = request("GET", "/api/state")["state"]
    settle_tick = state["tick"]

    # Concurrent settlement submissions for the same tick: together they may
    # claim each node-tick at most once.
    def settle():
        return request("POST", "/api/settlements", {"up_to_tick": settle_tick})

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        settle_results = list(pool.map(lambda _: settle(), range(2)))
    claimed_ids: set = set()
    created_total = 0
    for res in settle_results:
        for bill in res["created"]:
            created_total += bill["node_ticks"]
            for item in bill["items"]:
                assert item["record_id"] not in claimed_ids, "同一个节点拍进入了两张单"
                claimed_ids.add(item["record_id"])
    state = request("GET", "/api/state")["state"]
    open_after = state["settlement"]["open_node_ticks"]
    assert open_after == 0, f"并发结算后应无未结用量，实际 {open_after}"
    assert created_total == len(claimed_ids)
    print("concurrent billing OK: claimed", len(claimed_ids), "unique node-ticks, open =", open_after)

    # A brand new tick produces new usage; force the next write to fail: the
    # bill must report failed, keep usage open, and a retry must settle it.
    request("POST", "/api/tick", {"count": 1})
    state = request("GET", "/api/state")["state"]
    new_tick = state["tick"]
    request("POST", "/api/settlements/fail-next-write", {"enabled": True})
    failed = request("POST", "/api/settlements", {"up_to_tick": new_tick})
    assert not failed["empty"]
    failed_bill = failed["created"][0]["id"]
    # Wait for the background writer via polling (test process has no core ref).
    for _ in range(50):
        state = request("GET", "/api/state")["state"]
        if state["settlement"]["in_flight_bills"] == 0:
            break
        time.sleep(0.1)
    state = request("GET", "/api/state")["state"]
    bill = next(x for x in state["settlement"]["bills"] if x["id"] == failed_bill)
    assert bill["status"] == "failed", bill
    assert state["settlement"]["open_node_ticks"] >= 1, "写盘失败后用量应仍可结算"
    print("failed write OK:", failed_bill, "->", bill["error"])

    retry = request("POST", "/api/settlements", {"up_to_tick": new_tick})
    assert not retry["empty"]
    retry_bill = retry["created"][0]["id"]
    for _ in range(50):
        state = request("GET", "/api/state")["state"]
        if state["settlement"]["in_flight_bills"] == 0:
            break
        time.sleep(0.1)
    state = request("GET", "/api/state")["state"]
    settled = next(x for x in state["settlement"]["bills"] if x["id"] == retry_bill)
    assert settled["status"] == "settled"
    assert state["settlement"]["open_node_ticks"] == 0
    print("retry after write failure OK:", retry_bill, "settled, open = 0")

    # No-usage settlement must signal emptiness rather than create a bill.
    empty = request("POST", "/api/settlements", {"up_to_tick": new_tick})
    assert empty["empty"] is True
    assert empty["created"] == []
    print("empty settlement OK:", empty["message"])

    print("SMOKE_HTTP_OK")


if __name__ == "__main__":
    main()
