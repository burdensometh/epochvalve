"""Compose integration scenario using only the public HTTP contract."""

import json
import os
from pathlib import Path
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

COORD = Path("/coord")
BASE = os.environ.get("EV_VERIFY_URL", "http://gateway:8080")
TENANT = "synthetic"
DEVICE_ROOT = "/v1/devices/" + TENANT
STAMP = "2026-11-20T11:12:13.123456789Z"


def mark(name, value):
    path = COORD / name
    tmp = path.with_name(f".{name}.{os.getpid()}")
    tmp.write_text(str(value), encoding="ascii")
    tmp.replace(path)


def wait_for(label, check, seconds=65):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if (COORD / "abort").is_file():
            raise RuntimeError(f"scenario aborted while waiting for {label}")
        answer = check()
        if answer:
            return answer
        time.sleep(0.12)
    raise TimeoutError(label)


def http(path, data=None, status=200):
    headers = {"Accept": "application/json"}
    body = None
    if data is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(data).encode("utf-8")
    request = Request(BASE + path, data=body, headers=headers)
    try:
        with urlopen(request, timeout=14) as response:
            code, raw = response.status, response.read()
    except HTTPError as exc:
        code, raw = exc.code, exc.read()
    if code != status:
        raise AssertionError(f"{path}: expected HTTP {status}, got {code}: {raw[:512]!r}")
    return json.loads(raw)


def ready():
    try:
        return http("/health/ready")["status"] == "ready"
    except (URLError, OSError, AssertionError):
        return False


def claim(source, boot, previous, agent, status=201):
    return http("/v1/epochs", {
        "tenant": TENANT, "source": source, "boot": boot,
        "previous_epoch": previous, "agent": agent,
    }, status)


def event(source, boot, number, reading):
    return {
        "tenant": TENANT, "source": source, "boot": boot, "sequence": number,
        "body": {
            "kind": "pressure", "observed_at": STAMP, "reading": reading, "units": "pa",
            "tags": {"zone": "test"},
        },
    }


def put(source, boot, number, reading, status=201):
    return http("/v1/events", event(source, boot, number, reading), status)


def current(source):
    return http(DEVICE_ROOT + f"/{source}/current")


def progress(writer):
    path = COORD / f"{writer}.progress"
    return int(path.read_text(encoding="ascii")) if path.is_file() else 0


def work(writer):
    wait_for("admission start", lambda: (COORD / "start").is_file())
    source = f"client-{writer}"
    wait_for("route writer admission", lambda: (COORD / "writer-ready").is_file())
    last = 0
    while not (COORD / "finish").is_file():
        if (COORD / "abort").is_file():
            raise RuntimeError("controller aborted")
        number = last + 1
        response = http("/v1/events/batch", {"events": [
            event(source, "live", number, 1000 + number),
            event(source, "retired", number, -number),
        ]}, 201)
        active, retired = response["events"]
        assert (active["epoch"], retired["epoch"]) == (2, 1)
        assert active["event_id"] != retired["event_id"]
        assert active["commit"] + 1 == retired["commit"]
        assert active["route_revision"] == retired["route_revision"]
        mark(f"{writer}.progress", number)
        mark(f"{writer}.revision-{active['route_revision']}", active["commit"])
        last = number
        if last >= 1800:
            raise RuntimeError("writer budget reached before completion")
        time.sleep(0.035)
    assert last >= 3
    print(json.dumps({"writer": writer, "batches": last, "accepted": last * 2}))


def await_revision(revision, after):
    def both():
        return all((COORD / f"{worker}.revision-{revision}").is_file() and
                   progress(worker) > after[worker] for worker in ("a", "b"))
    wait_for(f"writes by both clients at revision {revision}", both)


def route_change(identity, revision, destination):
    return http("/v1/routes/changes", {
        "id": identity, "expected_revision": revision, "destination": destination,
        "reason": "synthetic online migration",
    }, 202)


def exercise_identity():
    first = claim("shared", "boot-one", 0, "agent-a")
    assert first["epoch"] == 1
    old = put("shared", "boot-one", 9, 109)
    second = claim("shared", "boot-two", 1, "agent-a")
    assert second["epoch"] == 2 and current("shared")["event"] is None
    assert claim("shared", "boot-one", 0, "agent-a", 200)["active_epoch"] == 2
    claim("shared", "stale-claim", 1, "agent-b", 409)
    head = put("shared", "boot-two", 9, 209)
    late = put("shared", "boot-one", 999999, 110)
    duplicate = put("shared", "boot-two", 9, 209, 200)
    assert old["event_id"] != head["event_id"] and late["epoch"] == 1
    assert duplicate["duplicate"] and duplicate["commit"] == head["commit"]
    assert put("shared", "boot-two", 9, 210, 409)["code"] == "conflict"
    failed_batch = [event("shared", "boot-two", 10, 210), event("shared", "boot-two", 9, 999)]
    assert http("/v1/events/batch", {"events": failed_batch}, 409)["code"] == "conflict"
    http(DEVICE_ROOT + "/shared/events/2/10", status=404)
    assert put("shared", "unknown", 901, 10, 404)["code"] == "not_found"
    assert current("shared")["event"]["event_id"] == head["event_id"]
    old_read = http(DEVICE_ROOT + "/shared/events/1/9")
    assert old_read["body"]["reading"] == 109
    result = http(DEVICE_ROOT + "/shared/events?limit=1")
    next_page = http(DEVICE_ROOT + f"/shared/events?after={result['next_after']}"
                     f"&through={result['through_commit']}")
    keys = [row["event_id"] for row in result["events"] + next_page["events"]]
    assert keys == [old["event_id"], head["event_id"], late["event_id"]]
    return head


def physical_report(through):
    after, matched = 0, 0
    while after < through:
        report = http(f"/v1/audit?after={after}&through={through}&scan=32")
        assert report["counts"] == {}, report
        assert report["legacy_rows"] == report["target_rows"] == report["receipt_rows"]
        matched += report["matched"]
        after = report["scanned"]["through"]
    assert matched == through


def delivery_contract(head):
    # Every newly published envelope carries a fingerprint, so a healthy
    # projection records fingerprint-confirmed receipts rather than only
    # reference confirmations. The same commit stays a single receipt row.
    receipt = wait_for(
        "fingerprint-confirmed target receipt",
        lambda: (x if (x := http(f"/v1/receipts/{head['commit']}"))["confirmation_mode"]
                 == "fingerprint_confirmed" else None))
    assert receipt["has_matching_receipt"] and receipt["content_fingerprint"]
    assert len(receipt["content_fingerprint"]) == 64
    again = http(f"/v1/receipts/{head['commit']}")
    assert again["content_fingerprint"] == receipt["content_fingerprint"]
    assert again["rejections"] == []
    quarantined = http(f"/v1/transport/rejections?commit={head['commit']}")
    assert quarantined == []


def generation_isolation():
    # A retired boot and a restarted boot reuse sequence 9 and must land in
    # their own generations with distinct events, commits and target rows.
    # Re-posting identical samples returns the original commits as duplicates.
    old = put("shared", "boot-one", 9, 109, 200)
    new = put("shared", "boot-two", 9, 209, 200)
    assert old["epoch"] == 1 and new["epoch"] == 2 and old["duplicate"] and new["duplicate"]
    assert old["event_id"] != new["event_id"]
    for receipt_commit in (old["commit"], new["commit"]):
        row = wait_for(
            "separate generations each projected",
            lambda c=receipt_commit: (x if (x := http(f"/v1/receipts/{c}"))["has_matching_receipt"] else None))
        assert row["confirmation_mode"] == "fingerprint_confirmed", row
    legacy_generation = http(DEVICE_ROOT + "/shared/events/1/9")
    active_generation = http(DEVICE_ROOT + "/shared/events/2/9")
    assert legacy_generation["event_id"] == old["event_id"]
    assert active_generation["event_id"] == new["event_id"]


def controller():
    wait_for("gateway", ready)
    head = exercise_identity()
    for worker in ("a", "b"):
        assert claim(f"client-{worker}", "retired", 0, "writer")["epoch"] == 1
        assert claim(f"client-{worker}", "live", 1, "writer")["epoch"] == 2
    mark("writer-ready", 1)
    mark("start", 1)
    await_revision(1, {"a": 0, "b": 0})

    pending = route_change("move-target", 1, "target")
    route_id = "/v1/routes/changes/move-target"
    reports = http(route_id + "/approve", {}, 409)
    assert reports["code"] == "target_behind" and reports["coverage"]["missing"] > 0
    assert http("/v1/routes")["mode"] == "legacy"
    assert current("shared")["served_from"] == "legacy"
    assert not http(f"/v1/receipts/{head['commit']}")["has_matching_receipt"]
    pending_progress = {worker: progress(worker) for worker in ("a", "b")}
    await_revision(1, pending_progress)
    mark("resume-consumer", 1)

    coverage = wait_for("physical cutover coverage",
                        lambda: (x if (x := http(route_id + "/coverage"))["matched"] == pending["fence"] else None))
    assert coverage["checked_through"] == pending["fence"] and coverage["missing"] == 0
    approved = http(route_id + "/approve", {})
    assert approved["result_revision"] == 2 and approved["fence"] == pending["fence"]
    await_revision(2, pending_progress)
    assert current("shared")["served_from"] == "target"
    assert http(f"/v1/receipts/{head['commit']}")["has_matching_receipt"]
    delivery_contract(head)

    rollback_progress = {worker: progress(worker) for worker in ("a", "b")}
    route_change("return-legacy", 2, "legacy")
    assert http("/v1/routes/changes/return-legacy/approve", {})["result_revision"] == 3
    await_revision(3, rollback_progress)
    result = current("shared")
    assert result["served_from"] == "legacy" and result["event"]["event_id"] == head["event_id"]
    assert [row["mode"] for row in http("/v1/routes/history")] == ["legacy", "target", "legacy"]
    mark("finish", 1)
    wait_for("writer shutdown", lambda: all((COORD / f"{worker}.done").is_file() for worker in ("a", "b")))

    end = http("/v1/audit?scan=1")["primary_watermark"]
    wait_for("last independent target receipt",
             lambda: http(f"/v1/receipts/{end}")["has_matching_receipt"])
    wait_for("contiguous delivery", lambda: http("/v1/audit/frontier")["prefix_counts"]["receipts"] == end)
    assert end == 3 + 2 * (progress("a") + progress("b"))
    physical_report(end)
    generation_isolation()
    assert http("/v1/audit/heads/" + TENANT + "/shared")["flags"] == []
    epochs = http("/v1/audit/epochs/" + TENANT + "/shared")["epochs"]
    assert [(row["epoch"], row["accepted"], row["accepted_after_retirement"], row["flags"])
            for row in epochs] == [(1, 2, 1, []), (2, 1, 0, [])]
    assert http(f"/v1/transport/commits/{head['commit']}")["state"] == "projected"
    print(json.dumps({"asserted": "online cutover, rollback, physical parity",
                      "cutover_fence": pending["fence"], "final_commits": end}))


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "controller":
        controller()
    elif action == "writer" and sys.argv[2] in ("a", "b"):
        work(sys.argv[2])
        mark(f"{sys.argv[2]}.done", 1)
    else:
        sys.exit("unknown scenario role")
