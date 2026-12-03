#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28,<1"]
# ///
"""Bind-mount hot-reload verification: host-side in-place edits of the config.

Requires the plain sample stack (``mise run sample-apps``) and the Docker
CLI. The Compose file mounts the config as a *single file*
(``./vestibule.yaml:/etc/vestibule/config.yaml:ro``), which is the shape the
in-process hardlink test cannot reproduce: inside the container the config's
parent directory is a different directory inode than the host directory, so
the watcher's parent-directory watch is blind to everything written on the
host, and only the watch on the config file's own inode can see an in-place
edit. The script:

1. recreates the vestibule container so the mount is pinned to the current
   host inode (a rename-based sync such as plain ``rsync`` leaves the
   container pinned to the old inode);
2. control: creates a sibling file in the host config directory and checks
   that *no* reload fires — parent-directory events from the host never
   cross the mount boundary, so the reload in step 3 is attributable to the
   file watch alone;
3. appends a comment to ``vestibule.yaml`` in place (same inode, host side)
   and checks that exactly one reload fires by itself — no ``POST
   /reload``, no ``SIGHUP``, no container restart — and that the counter
   then stays stable (no reload loop);
4. restores the original file content in place and checks that this edit
   fires exactly one more reload.

Exit code 0 = the behavior holds; non-zero with a ``FAIL:`` message
otherwise.
"""

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

ADMIN_URL = f"http://localhost:{os.environ.get('VESTIBULE_ADMIN_PORT', '8081')}"
SAMPLE_APPS_DIR = Path(__file__).resolve().parent
CONFIG_PATH = SAMPLE_APPS_DIR / "vestibule.yaml"
SIBLING_PATH = SAMPLE_APPS_DIR / ".bind-mount-reload-verify-sibling"
CONTAINER = "vestibule-sample-apps-vestibule-1"

# The watcher debounces at 200 ms; every window spans several debounce windows.
WINDOW_SECONDS = 1.0
POLL_INTERVAL_SECONDS = 0.05
EDIT_MARKER = "# bind-mount-reload-verify in-place edit"


def fail(message: str) -> None:
    print(f"FAIL: {message}", file=sys.stderr)
    sys.exit(1)


def compose(*args: str) -> None:
    subprocess.run(
        ["docker", "compose", *args],
        cwd=SAMPLE_APPS_DIR,
        check=True,
        capture_output=True,
        text=True,
    )


def container_state() -> tuple[str, str]:
    """The container's start time and PID: both must survive the edits."""
    output = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.StartedAt}} {{.State.Pid}}", CONTAINER],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    started_at, pid = output.split()
    return started_at, pid


def config_status(client: httpx.Client) -> dict:
    status = client.get(f"{ADMIN_URL}/status")
    status.raise_for_status()
    return status.json()["config"]


def reloads(client: httpx.Client) -> int:
    return config_status(client)["reloads"]


def wait_for_reloads(client: httpx.Client, expected: int, what: str) -> None:
    """Waits until the reload counter reaches `expected`."""
    deadline = time.monotonic() + 5 * WINDOW_SECONDS
    while time.monotonic() < deadline:
        if reloads(client) >= expected:
            return
        time.sleep(POLL_INTERVAL_SECONDS)
    fail(f"{what}: reloads did not reach {expected} within {5 * WINDOW_SECONDS:.0f}s")


def assert_reloads_stable(client: httpx.Client, expected: int, what: str) -> None:
    """Checks that the reload counter stays at `expected` for a window."""
    deadline = time.monotonic() + WINDOW_SECONDS
    while time.monotonic() < deadline:
        current = reloads(client)
        if current != expected:
            fail(f"{what}: reloads moved from {expected} to {current} within the window")
        time.sleep(POLL_INTERVAL_SECONDS)


def append_in_place(path: Path, text: str) -> None:
    """Appends `text` without replacing the file: the inode is preserved."""
    with open(path, "r+b") as file:
        file.seek(0, os.SEEK_END)
        file.write(text.encode())


def rewrite_in_place(path: Path, content: bytes) -> None:
    """Overwrites the file content without replacing the inode."""
    with open(path, "r+b") as file:
        file.write(content)
        file.truncate(len(content))


def main() -> None:
    if not CONFIG_PATH.is_file():
        fail(f"{CONFIG_PATH} is missing; run the script from the sample-apps checkout")

    # Re-pin the single-file mount to the current host inode.
    compose("up", "-d", "--force-recreate", "--no-deps", "--no-build", "vestibule")
    with httpx.Client(timeout=2.0) as client:
        deadline = time.monotonic() + 30.0
        while True:
            try:
                if client.get(f"{ADMIN_URL}/healthz").status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.monotonic() > deadline:
                fail("vestibule did not become healthy within 30s after the recreate")
            time.sleep(0.2)

        started_at, pid = container_state()
        inode = os.stat(CONFIG_PATH).st_ino
        original = CONFIG_PATH.read_bytes()
        baseline = reloads(client)
        try:
            # Control: a host-side sibling file is a parent-directory event
            # on the host only; it must not reach the container's watch.
            SIBLING_PATH.write_text("sibling\n")
            time.sleep(WINDOW_SECONDS)
            if reloads(client) != baseline:
                fail(
                    "control: a host-side sibling file fired a reload, so the "
                    "parent-directory watch does cross the mount boundary and the "
                    "in-place edit below would not discriminate the file watch"
                )

            # Host-side in-place edit: same inode, no rename, no truncate.
            append_in_place(CONFIG_PATH, f"\n{EDIT_MARKER} {time.time():.3f}\n")
            if os.stat(CONFIG_PATH).st_ino != inode:
                fail("the in-place edit replaced the config inode")
            wait_for_reloads(client, baseline + 1, "in-place edit through the bind mount")
            assert_reloads_stable(client, baseline + 1, "after the in-place edit")

            # Restore the original content the same way; it is a second edit.
            rewrite_in_place(CONFIG_PATH, original)
            if CONFIG_PATH.read_bytes() != original:
                fail("the config file was not restored to its original content")
            wait_for_reloads(client, baseline + 2, "restoring the original content")
            assert_reloads_stable(client, baseline + 2, "after restoring the content")

            if config_status(client)["last_reload_error"] is not None:
                fail(f"reload reported an error: {config_status(client)['last_reload_error']}")
        finally:
            SIBLING_PATH.unlink(missing_ok=True)
            if CONFIG_PATH.read_bytes() != original:
                rewrite_in_place(CONFIG_PATH, original)

        if container_state() != (started_at, pid):
            fail("the container was restarted during the verification")
        print(
            f"PASS: control sibling file fired no reload; in-place host edit fired "
            f"exactly one reload ({baseline} -> {baseline + 1}), restore one more "
            f"({baseline + 1} -> {baseline + 2}); no restart, no loop"
        )


if __name__ == "__main__":
    main()
