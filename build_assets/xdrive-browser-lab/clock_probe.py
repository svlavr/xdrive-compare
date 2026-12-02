"""Bound each VPS UTC offset from the Chrome machine using SSH round trips."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import time

from run import Peer


def sample(peer):
    start = time.time_ns()
    remote = int(peer.shell("date -u +%s%N"))
    end = time.time_ns()
    return {"lower_ms": round((remote - end) / 1e6, 3),
            "upper_ms": round((remote - start) / 1e6, 3),
            "rtt_ms": round((end - start) / 1e6, 3)}


def measure(peer):
    return min((sample(peer) for _ in range(3)), key=lambda row: row["rtt_ms"])


if __name__ == "__main__":
    key, known, client, server, output = sys.argv[1:]
    with ThreadPoolExecutor(2) as pool:
        rows = list(pool.map(measure, [Peer(peer, key, known, "") for peer in (client, server)]))
    Path(output).write_text(json.dumps(dict(zip(("client", "server"), rows)), indent=2) + "\n")
