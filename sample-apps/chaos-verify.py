#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28,<1"]
# ///
"""Chaos verification: Upstream network latency against the sample stack.

Requires the chaos stack (``mise run sample-apps-chaos-up``). The script:

1. applies a 12s downstream ``latency`` toxic to the Toxiproxy proxy —
   longer than vestibule's 10s upstream timeout and its 2s healthcheck
   timeout, so every delivery attempt and probe fails passively;
2. generates sample-app traffic and asserts that ingestion keeps answering
   fast (the SDK-facing latency stays low) while the disk Ingestion Queue
   accumulates (``vestibule_queue_items`` grows) and ``Upstream Health``
   flips to Unhealthy;
3. removes the toxic and asserts that the queue drains back to zero by
   itself and ``Upstream Health`` recovers — no restart, no manual action.

Exit code 0 = the behavior holds; non-zero with a ``FAIL:`` message
otherwise.
"""

import sys
import time

import httpx

TOXI_URL = "http://localhost:8474"
ADMIN_URL = "http://localhost:8081"
TRAFFIC_HOST = "localhost"
TRAFFIC_PORTS = (8001, 8002, 8003)
TRAFFIC_PATH = "/events"
TRAFFIC_PARAMS = {"count": 3, "environment": "production"}
TOXIC_NAME = "chaos-latency"
LATENCY_MS = 12000

# Every HTTP request the script issues, including the sample-app traffic.
REQUEST_TIMEOUT_S = 30.0
# Pause between traffic rounds so the sample apps keep up.
TRAFFIC_ROUND_PAUSE_S = 0.2
# Traffic rounds issued up front, before the ingestion latency measurement.
CHAOS_TRAFFIC_ROUNDS = 30
# Traffic rounds generated per poll while waiting for the queue to grow.
TRAFFIC_ROUNDS_PER_POLL = 5
# Poll cadence of `wait_for`.
POLL_INTERVAL_S = 1

# Ingestion must answer faster than this (ms) even while the Upstream is slow.
INGESTION_LATENCY_LIMIT_MS = 2000

# Seconds each `wait_for` phase may take before it is declared failed.
HEALTHY_BASELINE_BUDGET_S = 60
QUEUE_ACCUMULATION_BUDGET_S = 60
UNHEALTHY_BUDGET_S = 40
DRAIN_BUDGET_S = 120
RECOVERY_BUDGET_S = 40

# Metric name -> parsed gauge value from the Prometheus text exposition.
GAUGES = ("vestibule_queue_items", "vestibule_upstream_healthy")


def gauge(client: httpx.Client, name: str) -> float:
    body = client.get(f"{ADMIN_URL}/metrics").text
    for line in body.splitlines():
        if line.startswith(f"{name} "):
            return float(line.rsplit(" ", 1)[1])
    raise RuntimeError(f"metric {name} not found in the exposition")


def sample_app_events(client: httpx.Client, port: int) -> httpx.Response:
    """One sample-app `/events` request: the unit of all generated traffic."""
    return client.get(
        f"http://{TRAFFIC_HOST}:{port}{TRAFFIC_PATH}",
        params=TRAFFIC_PARAMS,
    )


def generate_traffic(client: httpx.Client, rounds: int) -> None:
    for _ in range(rounds):
        for port in TRAFFIC_PORTS:
            sample_app_events(client, port)
        time.sleep(TRAFFIC_ROUND_PAUSE_S)


def ingestion_latency_ms(client: httpx.Client) -> float:
    response = sample_app_events(client, TRAFFIC_PORTS[0])
    return response.elapsed.total_seconds() * 1000.0


def wait_for(
    client: httpx.Client,
    condition,
    budget_s: float,
    fail_message: str,
    traffic_rounds: int = 0,
) -> None:
    deadline = time.monotonic() + budget_s
    while time.monotonic() < deadline:
        if condition(client):
            return
        if traffic_rounds:
            generate_traffic(client, traffic_rounds)
        time.sleep(POLL_INTERVAL_S)
    print(f"FAIL: {fail_message}")
    sys.exit(1)


def main() -> None:
    with httpx.Client(timeout=REQUEST_TIMEOUT_S) as client:
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 1.0,
            HEALTHY_BASELINE_BUDGET_S,
            "Upstream Health never reached Healthy before the chaos phase",
        )
        baseline_items = gauge(client, "vestibule_queue_items")
        print(f"==> baseline: queue_items={baseline_items} upstream_healthy=1")

        print(f"==> applying {LATENCY_MS}ms downstream latency toxic")
        response = client.post(
            f"{TOXI_URL}/proxies/nginx/toxics",
            json={
                "name": TOXIC_NAME,
                "type": "latency",
                "stream": "downstream",
                "toxicity": 1.0,
                "attributes": {"latency": LATENCY_MS},
            },
        )
        if response.status_code not in (200, 201):
            print(f"FAIL: toxic creation returned {response.status_code}: {response.text}")
            sys.exit(1)

        print("==> generating traffic under latency")
        generate_traffic(client, CHAOS_TRAFFIC_ROUNDS)

        latency = ingestion_latency_ms(client)
        print(f"==> ingestion latency under chaos: {latency:.2f}ms")
        if latency >= INGESTION_LATENCY_LIMIT_MS:
            print(f"FAIL: ingestion must stay fast while the Upstream is slow ({latency:.2f}ms)")
            sys.exit(1)

        print("==> waiting for the Ingestion Queue to accumulate")
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_queue_items") > baseline_items,
            QUEUE_ACCUMULATION_BUDGET_S,
            "the queue never accumulated under latency",
            traffic_rounds=TRAFFIC_ROUNDS_PER_POLL,
        )
        print(f"==> queue accumulated: queue_items={gauge(client, 'vestibule_queue_items')}")

        # The healthcheck (2s timeout, 5s interval, unhealthy_threshold 3)
        # needs three failed probes to flip the gauge.
        print("==> waiting for Upstream Health to flip to Unhealthy")
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 0.0,
            UNHEALTHY_BUDGET_S,
            "Upstream Health did not flip to Unhealthy under a 12s latency toxic",
        )
        print("==> Upstream Health is Unhealthy (passive failure confirmed)")

        print("==> removing the toxic")
        response = client.delete(f"{TOXI_URL}/proxies/nginx/toxics/{TOXIC_NAME}")
        if response.status_code not in (200, 204):
            print(f"FAIL: toxic removal returned {response.status_code}")
            sys.exit(1)

        print("==> waiting for the queue to drain by itself")
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_queue_items") == 0.0,
            DRAIN_BUDGET_S,
            "the queue did not drain after the toxic was removed "
            f"(queue_items={gauge(client, 'vestibule_queue_items')})",
        )
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 1.0,
            RECOVERY_BUDGET_S,
            "Upstream Health did not recover",
        )

        print(
            f"==> recovered: queue_items={gauge(client, 'vestibule_queue_items')} "
            f"upstream_healthy={gauge(client, 'vestibule_upstream_healthy')}"
        )
        print("PASS: queue accumulated under latency and drained by itself after recovery")


if __name__ == "__main__":
    main()
