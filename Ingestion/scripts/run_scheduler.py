"""Run the three stream collectors on a fixed interval (used by the `scheduler` container)."""
from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

COLLECTORS = ("weather_stream", "air_stream", "aqicn_air_stream")
ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    interval = float(os.getenv("COLLECT_INTERVAL_MINUTES", "15")) * 60
    state = Path(os.getenv("SCHEDULER_STATE_DIR", str(ROOT.parent / "checkpoint" / "scheduler")))
    state.mkdir(parents=True, exist_ok=True)
    while True:
        started = time.monotonic()
        for name in COLLECTORS:
            command = [sys.executable, str(ROOT / "collectors" / f"{name}_collector.py"),
                       "--run-once", "--checkpoint-file", str(state / f"{name}.json")]
            result = subprocess.run(command)
            print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC {name}: exit {result.returncode}", flush=True)
        time.sleep(max(0.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
