#!/usr/bin/env python3
"""Kubernetes ConfigMap hot-reload verification: the `..data` symlink swap.

Runs on a host that has a local Kubernetes cluster (for example `kind`) with
`kubectl` pointed at it, against a release of the `vestibule` chart installed
with `config.rolloutOnChange: false` and a stub Upstream that answers `201`
(a stub nginx Deployment with `curl` on the node serves as the fast client):

    python3 sample-apps/configmap-reload-verify.py

A ConfigMap volume is a kubelet-managed *directory*: on every update kubelet
atomically swaps the ``..data`` symlink inside it, which is the event the
parent-directory watch was built for (the Docker single-file bind mount that
``bind-mount-reload-verify.py`` covers pins one inode instead). The script:

1. records the pod's start time, restart count and container id, which must
   all survive every step (no restart anywhere);
2. lifts the default ``event`` limit through the ConfigMap and checks that
   the reload applies by itself within the kubelet sync period and that the
   new limit is observable (a burst above the old one is fully accepted);
3. pushes invalid YAML: the reload is rejected (``reload-failed``,
   ``vestibule_config_reload_success`` flips to ``0``), the previous
   configuration keeps serving, and a valid update recovers (``loaded``);
4. with a very low refill rate (one token per 100 s, so the kubelet delay
   cannot refill the bucket), exhausts a bucket, reloads a change that does
   not touch that bucket's rule, and checks that the bucket was preserved:
   the request is still rate limited and ``Retry-After`` shrank by the
   elapsed time, where a reset would have granted a fresh burst;
5. measures the ``kubectl patch`` -> reload latency of every step and reports
   the range, so operators know what delay to expect.

Requests are sent from inside the cluster (``kubectl exec`` into the stub
Upstream pod, which ships ``curl``): ``kubectl port-forward`` adds roughly
200 ms per request, which at the default limits refills a token per request
and hides the rate limit entirely.

Exit code 0 = the behavior holds; non-zero with a ``FAIL:`` message
otherwise. The ConfigMap is restored to its original content on exit.
"""

import json
import re
import subprocess
import sys
import time

NAMESPACE = "vestibule-test"
RELEASE = "vestibule"
POD = f"{RELEASE}-0"
CONFIG_MAP = RELEASE
STUB_POD_SELECTOR = "app=sentry-nginx"

# The kubelet sync period (1m by default) bounds the propagation and the
# watcher debounces at 200 ms; anything slower than this is a broken watcher.
MAX_RELOAD_SECONDS = 90.0
POLL_INTERVAL_SECONDS = 0.5
# One token per 100 s: the bucket cannot refill during the kubelet delay.
SLOW_RATE = "0.01"
SLOW_BURST = 10
FAST_RATE = "50"
FAST_BURST = 100


def fail(message: str) -> None:
    print(f"FAIL: {message}", file=sys.stderr)
    sys.exit(1)


def kubectl(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["kubectl", "-n", NAMESPACE, *args],
        check=True,
        capture_output=True,
        text=True,
    )


def stub_pod() -> str:
    pods = json.loads(
        kubectl("get", "pods", "-l", STUB_POD_SELECTOR, "-o", "json").stdout
    )["items"]
    if not pods:
        fail(f"no pod matches {STUB_POD_SELECTOR!r} in {NAMESPACE}")
    return pods[0]["metadata"]["name"]


class Cluster:
    """The in-cluster client and the pod identity under test."""

    def __init__(self) -> None:
        self.stub = stub_pod()
        self.service = kubectl(
            "get", "svc", RELEASE, "-o", "jsonpath={.spec.clusterIP}"
        ).stdout.strip()

    def curl(self, path: str, body: str, count: int = 1) -> list[tuple[int, str]]:
        """`count` POSTs of `body` in a tight loop: (status, Retry-After) each."""
        script = (
            f"for i in $(seq 1 {count}); do "
            f"curl -s -o /dev/null -w '%{{http_code}} %header{{retry-after}}\\n' "
            f"-X POST 'http://{self.service}:8080{path}' "
            f"-H 'Content-Type: application/json' -d '{body}'; done"
        )
        output = kubectl("exec", self.stub, "--", "sh", "-c", script).stdout
        results = []
        for line in output.splitlines():
            parts = line.split()
            if parts:
                results.append((int(parts[0]), parts[1] if len(parts) > 1 else ""))
        if len(results) != count:
            fail(f"expected {count} responses, parsed {len(results)} from:\n{output}")
        return results

    def status(self) -> dict:
        raw = kubectl(
            "exec", self.stub, "--", "curl", "-s", f"http://{self.service}:8081/status"
        ).stdout
        return json.loads(raw)["config"]

    def metric(self, name: str) -> str:
        raw = kubectl(
            "exec", self.stub, "--", "curl", "-s", f"http://{self.service}:8081/metrics"
        ).stdout
        for line in raw.splitlines():
            if line.startswith(name + " "):
                return line.split()[1]
        fail(f"metric {name} not found in /metrics")

    def identity(self) -> tuple[str, str, str]:
        pod = json.loads(kubectl("get", "pod", POD, "-o", "json").stdout)
        container = pod["status"]["containerStatuses"][0]
        return (
            pod["status"]["startTime"],
            str(container["restartCount"]),
            container["containerID"],
        )


def config_map_document() -> dict:
    return json.loads(kubectl("get", "configmap", CONFIG_MAP, "-o", "json").stdout)


def apply_config_map(document: dict) -> None:
    subprocess.run(
        [
            "kubectl",
            "-n",
            NAMESPACE,
            "patch",
            "configmap",
            CONFIG_MAP,
            "--type",
            "merge",
            "--patch-file",
            "/dev/stdin",
        ],
        input=json.dumps({"data": document["data"]}),
        check=True,
        capture_output=True,
        text=True,
    )


def with_rate_limits(text: str, *, rate: str, burst: int, max_buckets: int) -> str:
    """Replaces the whole `rate_limits` block (Helm renders keys
    alphabetically, so the block ends where `server:` starts)."""
    block = (
        "rate_limits:\n"
        "  bucket_ttl: 10m\n"
        "  defaults:\n"
        "    event:\n"
        f"      burst: {burst}\n"
        f"      rate: {rate}\n"
        f"  max_buckets: {max_buckets}\n"
    )
    replaced, count = re.subn(
        r"^rate_limits:\n.*?(?=^server:\n)", lambda _: block, text, flags=re.M | re.S
    )
    if count != 1:
        fail(f"expected one rate_limits block in the rendered config, found {count}")
    return replaced


def wait_for(cluster: Cluster, what: str, done) -> float:
    """Waits until `done()` holds; returns the seconds elapsed."""
    started = time.monotonic()
    while time.monotonic() - started < MAX_RELOAD_SECONDS:
        if done():
            return time.monotonic() - started
        time.sleep(POLL_INTERVAL_SECONDS)
    fail(f"{what}: not observed within {MAX_RELOAD_SECONDS:.0f}s")


def main() -> None:
    cluster = Cluster()
    identity = cluster.identity()
    latencies: list[tuple[str, float]] = []
    original = config_map_document()
    event = "/api/1/store/?sentry_key=k"
    body = '{"environment":"production","message":"e"}'

    def reloads() -> int:
        return int(cluster.status()["reloads"])

    def push(document: dict, what: str) -> None:
        """Applies the ConfigMap and waits for the reload it must trigger."""
        apply_config_map(document)
        baseline = reloads()
        elapsed = wait_for(cluster, what, lambda: reloads() > baseline)
        latencies.append((what, elapsed))
        print(f"  {what}: reload after {elapsed:.1f}s")

    try:
        print("== identity ==")
        print(f"  startTime={identity[0]} restarts={identity[1]} id=...{identity[2][-12:]}")
        if cluster.status()["status"] != "loaded":
            fail("the release is not in the loaded state at the start")

        print("== 1. lift the limit through the ConfigMap ==")
        document = config_map_document()
        document["data"]["config.yaml"] = with_rate_limits(
            document["data"]["config.yaml"], rate=FAST_RATE, burst=FAST_BURST, max_buckets=10_000
        )
        push(document, "lift the limit")
        accepted = sum(code == 201 for code, _ in cluster.curl(event, body, count=FAST_BURST))
        if accepted != FAST_BURST:
            fail(f"new limit not observable: {accepted} of {FAST_BURST} accepted, expected all")

        print("== 2. invalid YAML is rejected, the previous config keeps serving ==")
        baseline = reloads()
        document["data"]["config.yaml"] = 'server:\n  data_plane_addr: "0.0.0.0:8080\n'
        apply_config_map(document)
        started = time.monotonic()
        wait_for(cluster, "invalid YAML", lambda: cluster.status()["status"] == "reload-failed")
        latencies.append(("invalid YAML", time.monotonic() - started))
        status = cluster.status()
        if status["reloads"] != baseline or not status["last_reload_error"]:
            fail(f"a rejected reload must not count and must carry the error: {status}")
        if cluster.metric("vestibule_config_reload_success") != "0":
            fail("vestibule_config_reload_success did not flip to 0")
        accepted = sum(code == 201 for code, _ in cluster.curl(event, body, count=FAST_BURST))
        if accepted != FAST_BURST:
            fail("the previous configuration stopped serving after the rejected reload")

        print("== 3. a valid update recovers ==")
        document["data"]["config.yaml"] = with_rate_limits(
            original["data"]["config.yaml"], rate=SLOW_RATE, burst=SLOW_BURST, max_buckets=10_000
        )
        apply_config_map(document)
        started = time.monotonic()
        wait_for(cluster, "recovery", lambda: cluster.status()["status"] == "loaded")
        latencies.append(("recovery", time.monotonic() - started))
        if cluster.metric("vestibule_config_reload_success") != "1":
            fail("vestibule_config_reload_success did not return to 1")

        print("== 4. the token bucket survives a reload that leaves its rule alone ==")
        cluster.curl(event, body, count=SLOW_BURST + 5)
        code, retry_after = cluster.curl(event, body)[0]
        if code != 429:
            fail(f"the bucket was not exhausted: got {code}")
        exhausted_at = time.monotonic()
        print(f"  exhausted: Retry-After={retry_after}")
        document["data"]["config.yaml"] = with_rate_limits(
            document["data"]["config.yaml"], rate=SLOW_RATE, burst=SLOW_BURST, max_buckets=20_000
        )
        push(document, "reload of an unrelated key")
        code, after = cluster.curl(event, body)[0]
        elapsed = time.monotonic() - exhausted_at
        if code != 429:
            fail(f"the bucket was reset by the reload: got {code} instead of 429")
        # Retry-After = (1 - tokens) / rate, so the refill of `elapsed`
        # seconds at `rate` lowers it by exactly `elapsed`.
        expected = float(retry_after) - elapsed
        if abs(float(after) - expected) > 2:
            fail(
                f"Retry-After {after} does not match the refill-only value {expected:.0f} "
                "(a reset would grant a fresh burst)"
            )
        print(f"  preserved: Retry-After={after} after {elapsed:.0f}s")

        print("== latency (ConfigMap change -> reload) ==")
        for what, seconds in latencies:
            print(f"  {what}: {seconds:.1f}s")
        print(f"  range: {min(s for _, s in latencies):.1f}s .. {max(s for _, s in latencies):.1f}s")

        if cluster.identity() != identity:
            fail(f"the pod was restarted: {identity} -> {cluster.identity()}")
    finally:
        apply_config_map(original)

    print(
        "PASS: ConfigMap updates reload without a restart; invalid YAML is rejected "
        "and recovers; the token bucket survives; no restart"
    )


if __name__ == "__main__":
    main()
