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
TRAFFIC_PORTS = (8001, 8002, 8003)
TOXIC_NAME = "chaos-latency"
LATENCY_MS = 12000

# Metric name -> parsed gauge value from the Prometheus text exposition.
GAUGES = ("vestibule_queue_items", "vestibule_upstream_healthy")


def gauge(client: httpx.Client, name: str) -> float:
    body = client.get(f"{ADMIN_URL}/metrics").text
    for line in body.splitlines():
        if line.startswith(f"{name} "):
            return float(line.rsplit(" ", 1)[1])
    raise RuntimeError(f"metric {name} not found in the exposition")


def generate_traffic(client: httpx.Client, rounds: int) -> None:
    for _ in range(rounds):
        for port in TRAFFIC_PORTS:
            client.get(
                f"http://localhost:{port}/events",
                params={"count": 3, "environment": "production"},
            )
        time.sleep(0.2)


def ingestion_latency_ms(client: httpx.Client) -> float:
    response = client.get(
        f"http://localhost:{TRAFFIC_PORTS[0]}/events",
        params={"count": 3, "environment": "production"},
    )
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
        time.sleep(1)
    print(f"FAIL: {fail_message}")
    sys.exit(1)


def main() -> None:
    with httpx.Client(timeout=30.0) as client:
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 1.0,
            60,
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
        generate_traffic(client, 30)

        latency = ingestion_latency_ms(client)
        print(f"==> ingestion latency under chaos: {latency:.2f}ms")
        if latency >= 2000:
            print(f"FAIL: ingestion must stay fast while the Upstream is slow ({latency:.2f}ms)")
            sys.exit(1)

        print("==> waiting for the Ingestion Queue to accumulate")
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_queue_items") > baseline_items,
            60,
            "the queue never accumulated under latency",
            traffic_rounds=5,
        )
        print(f"==> queue accumulated: queue_items={gauge(client, 'vestibule_queue_items')}")

        # The healthcheck (2s timeout, 5s interval, unhealthy_threshold 3)
        # needs three failed probes to flip the gauge.
        print("==> waiting for Upstream Health to flip to Unhealthy")
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 0.0,
            40,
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
            120,
            "the queue did not drain after the toxic was removed "
            f"(queue_items={gauge(client, 'vestibule_queue_items')})",
        )
        wait_for(
            client,
            lambda c: gauge(c, "vestibule_upstream_healthy") == 1.0,
            40,
            "Upstream Health did not recover",
        )

        print(
            f"==> recovered: queue_items={gauge(client, 'vestibule_queue_items')} "
            f"upstream_healthy={gauge(client, 'vestibule_upstream_healthy')}"
        )
        print("PASS: queue accumulated under latency and drained by itself after recovery")


if __name__ == "__main__":
    main()
