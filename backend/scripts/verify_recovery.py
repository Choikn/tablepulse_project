"""Verify D6 graceful-restart or hard-kill RuntimeState recovery in Compose."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

RUNTIME_STATE_PATH = "/var/lib/restaurant/runtime_state.json"
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--mode", choices=("restart", "kill"), default="kill")
    parser.add_argument("--timeout-seconds", type=float, default=30.0)
    args = parser.parse_args()
    base_url = args.base_url.rstrip("/")

    _wait_until_ready(base_url, args.timeout_seconds)
    before = _runtime_state()
    if args.mode == "restart":
        _compose("restart", "backend")
    else:
        _compose("kill", "backend")
        _compose("up", "-d", "backend")
    _wait_until_ready(base_url, args.timeout_seconds)
    after = _runtime_state()
    if after != before:
        raise RuntimeError("RuntimeState changed across backend recovery")
    print(f"D6 {args.mode} recovery passed: committed RuntimeState is unchanged.")


def _compose(*arguments: str) -> None:
    subprocess.run(
        ["docker", "compose", *arguments],
        cwd=PROJECT_ROOT,
        check=True,
    )


def _runtime_state() -> dict[str, object]:
    completed = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "backend",
            "python",
            "-c",
            (
                "import json; "
                f"print(json.dumps(json.load(open('{RUNTIME_STATE_PATH}'))))"
            ),
        ],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    document = json.loads(completed.stdout)
    if not isinstance(document, dict):
        raise RuntimeError("runtime state command returned a non-object JSON value")
    return document


def _wait_until_ready(base_url: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            with urlopen(f"{base_url}/healthz", timeout=2) as response:
                health = json.loads(response.read())
        except (HTTPError, URLError, OSError, TimeoutError):
            time.sleep(0.25)
            continue
        if health.get("status") == "ok" and health.get("runtime_state") == "ready":
            return
        time.sleep(0.25)
    raise RuntimeError(f"Backend did not become healthy within {timeout_seconds}s")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"D6 recovery verification failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
