"""Rollout and crash test on a kind cluster. Run by CI after the chart is installed.

The rollout must not lose a single stream. The crash will lose the streams of the killed pod, and
the test records how many, checks that no other pod's streams suffer, and checks that the money
those streams had reserved is accounted for.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

APP = "app.kubernetes.io/name=turnpike"
CONCURRENCY = 30


def kubectl(*args: str, stdin: str | None = None) -> str:
    result = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if result.returncode:
        raise SystemExit(f"kubectl {' '.join(args)} failed: {result.stderr}")
    return result.stdout


def pods() -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = json.loads(kubectl("get", "pods", "-l", APP, "-o", "json"))[
        "items"
    ]
    return items


def gateway_cli(*args: str) -> dict[str, Any]:
    output: dict[str, Any] = json.loads(kubectl("exec", "deploy/turnpike", "--", "turnpike", *args))
    return output


def start_load(name: str, key: str, seconds: int) -> None:
    env = {
        "GATEWAY_URL": "http://turnpike",
        "API_KEY": key,
        "CONCURRENCY": str(CONCURRENCY),
        "SECONDS_TO_RUN": str(seconds),
    }
    container = {
        "name": "load",
        "image": "turnpike:ci",
        "imagePullPolicy": "Never",
        "command": ["python", "/scripts/stream_load.py"],
        "env": [{"name": k, "value": v} for k, v in env.items()],
        "volumeMounts": [{"name": "scripts", "mountPath": "/scripts"}],
    }
    spec = {
        "restartPolicy": "Never",
        "containers": [container],
        "volumes": [{"name": "scripts", "configMap": {"name": "stream-load"}}],
    }
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name}, "spec": spec}
    kubectl("apply", "-f", "-", stdin=json.dumps(pod))
    kubectl("wait", f"pod/{name}", "--for=condition=Ready", "--timeout=60s")


def finish_load(name: str) -> list[dict[str, Any]]:
    kubectl("wait", f"pod/{name}", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=150s")
    records: list[dict[str, Any]] = json.loads(kubectl("logs", name))
    return records


def rollout(key: str) -> dict[str, Any]:
    old = {p["metadata"]["name"] for p in pods()}
    start_load("load-rollout", key, seconds=75)
    time.sleep(10)
    begun = time.time()
    kubectl("rollout", "restart", "deployment/turnpike")
    told_to_stop: dict[str, float] = {}
    while True:
        current = pods()
        for pod in current:
            meta = pod["metadata"]
            if stamp := meta.get("deletionTimestamp"):
                # Kubernetes stores the deadline, so go back by the grace period.
                deadline = datetime.fromisoformat(stamp).timestamp()
                told_to_stop[meta["name"]] = deadline - meta["deletionGracePeriodSeconds"]
        if not old & {p["metadata"]["name"] for p in current}:
            break
        if time.time() - begun > 180:
            raise SystemExit("the rollout did not finish")
        time.sleep(0.5)
    took = time.time() - begun
    records = finish_load("load-rollout")
    drained = [r for r in records if r["pod"] in told_to_stop and r["end"] > told_to_stop[r["pod"]]]
    return {
        "pods_replaced": len(old),
        "seconds": round(took, 1),
        "streams": len(records),
        "dropped": sum(r["error"] is not None for r in records),
        "errors": sorted({r["error"] for r in records if r["error"]}),
        "finished_by_a_pod_already_told_to_stop": sum(r["error"] is None for r in drained),
        "longest_finish_after_stop_s": round(
            max((r["end"] - told_to_stop[r["pod"]] for r in drained), default=0), 1
        ),
    }


def crash(key: str) -> dict[str, Any]:
    victim = pods()[0]
    name = victim["metadata"]["name"]
    node = victim["spec"]["nodeName"]
    container = victim["status"]["containerStatuses"][0]["containerID"].split("//")[1]
    start_load("load-crash", key, seconds=30)
    time.sleep(10)
    inspect = subprocess.run(
        ["docker", "exec", node, "crictl", "inspect", container],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    pid = str(json.loads(inspect.stdout)["info"]["pid"])
    killed_at = time.time()
    subprocess.run(["docker", "exec", node, "kill", "-9", pid], check=True)
    kubectl("wait", f"pod/{name}", "--for=condition=Ready=False", "--timeout=30s")
    kubectl("wait", f"pod/{name}", "--for=condition=Ready", "--timeout=60s")
    back_after = time.time() - killed_at
    records = finish_load("load-crash")
    failed = [r for r in records if r["error"]]
    open_then = [r for r in records if r["start"] < killed_at < r["end"]]
    on_victim = [r for r in open_then if r["pod"] == name]
    # Wait for the leases of the lost streams to run out, then let one request close them.
    time.sleep(max(0.0, killed_at + 47 - time.time()))
    start_load("load-after", key, seconds=1)
    after = finish_load("load-after")
    return {
        "streams": len(records),
        "open_when_killed": len(open_then),
        "open_on_the_killed_pod": len(on_victim),
        "failed": len(failed),
        "failed_mid_stream_on_the_killed_pod": sum(r["error"] is not None for r in on_victim),
        "failed_on_other_pods": sum(r["pod"] not in ("", name) for r in failed),
        "refused_before_reaching_a_pod": sum(r["pod"] == "" for r in failed),
        "last_failure_after_s": round(max((r["end"] - killed_at for r in failed), default=0), 1),
        "pod_ready_again_after_s": round(back_after, 1),
        "errors": sorted({r["error"] for r in failed}),
        "failures_once_recovered": sum(r["error"] is not None for r in after),
        "ledger": gateway_cli("team", "show", "load"),
    }


def main() -> None:
    gateway_cli("team", "set", "load", "--rpm=100000", "--tpm=100000000", "--budget-usd=100")
    key = gateway_cli("key", "create", "load")["key"]
    result = {"clients": CONCURRENCY, "rollout": rollout(key), "crash": crash(key)}
    print(json.dumps(result, indent=2))
    Path(sys.argv[1]).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")

    rolled, crashed = result["rollout"], result["crash"]
    assert isinstance(rolled, dict)
    assert isinstance(crashed, dict)
    checks = {
        "the rollout dropped no stream": rolled["dropped"] == 0,
        "streams were in fact finished by stopping pods":
            rolled["finished_by_a_pod_already_told_to_stop"] > 0,
        "the crash hit open streams": crashed["open_on_the_killed_pod"] > 0,
        "the crash did not touch other pods": crashed["failed_on_other_pods"] == 0,
        "service is whole again": crashed["failures_once_recovered"] == 0,
        "money held by the killed pod was charged": crashed["ledger"]["expired_usd"] > 0,
        "no hold is left open": crashed["ledger"]["open_holds"] == 0,
    }  # fmt: skip
    for text, passed in checks.items():
        print("ok  " if passed else "FAIL", text)
    if not all(checks.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
