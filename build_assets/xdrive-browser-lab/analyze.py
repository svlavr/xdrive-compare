"""Verify browser payloads and derive publication-safe timing data from a run."""
import argparse
from collections import Counter, deque
import csv
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
from statistics import median

PHASES = ("direct", "cold", "warm", "idle5", "idle30", "loaded")
DURATIONS = {"ns": 0.000001, "us": 0.001, "µs": 0.001, "ms": 1, "s": 1000, "m": 60000}
STAGES = {"http", "http_dispatch", "scheduled", "upload_done", "listed", "window_stale", "window_verified",
          "window_head_gap", "first_output", "frontier_wait", "frontier_wait_done", "output_wait",
          "receipt_start", "receipt_done", "receipt_seen", "read_rephase", "read_pause", "discovered"}
TRACE_COLUMNS = ("t_ms", "role", "session", "direction", "stage", "publication", "sequence", "request", "kind", "method", "status", "head", "listed",
                 "media", "bytes", "verified_ahead", "wall_gap_ms", "admission_ms", "lookahead_ms",
                 "permits_ms", "oauth_ms", "connection_ms", "first_byte_ms", "headers_ms", "consume_ms")


def go_ms(value):
    if not value or value == "-":
        return None
    scale = -1 if value.startswith("-") else 1
    terms = re.findall(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m)", value)
    return round(scale * sum(float(number) * DURATIONS[unit] for number, unit in terms), 3) if terms else None


def ms_iso(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000


def exact(row, size, seed):
    pattern = bytes(range(seed, 256)) + bytes(range(seed))
    expected = hashlib.sha256((pattern * ((size + 255) // 256))[:size]).hexdigest()
    return row.get("status") == 200 and row.get("size", row.get("bytes")) == size and row.get("hash") == expected


def clock_samples(root):
    path = root / "clock.json"
    return json.loads(path.read_text()) if path.exists() else None


def clock_offset(clock, role):
    if not clock:
        return 0
    bounds = clock[role]
    return (bounds["lower_ms"] + bounds["upper_ms"]) / 2


def build_requests(direct, drive, origin):
    rows = []
    summaries = []
    for phase in direct["phases"] + drive["phases"]:
        name = phase["phase"]
        page_exact = 0
        timing = {"/" + item["name"].split("/", 3)[-1]: item for item in phase.get("entries", [])}
        for path, entry, validity in (
            [(phase["path"], phase.get("nav") or {}, None)]
            + [(asset["path"], timing.get(asset["path"], {}),
                exact(asset, (4 + index * 6) << 10, index))
               for index, asset in enumerate(phase.get("assets", []))]
        ):
            page_exact += validity is True
            response = entry.get("responseStart", 0)
            start = entry.get("startTime", 0)
            request = entry.get("requestStart", 0)
            server = origin.get(path, {})
            rows.append({"phase": name, "path": path, "status": entry.get("responseStatus"), "connect_ms": round(
                entry.get("connectEnd", 0) - entry.get("connectStart", 0), 3) if entry else None,
                "before_request_ms": round(request - start, 3) if request else None,
                "wait_ms": round(response - request, 3) if response and request else None,
                "first_byte_ms": round(response - start, 3) if response else None,
                "start_t_ms": round(phase.get("timeOrigin", 0) + start, 3) if entry else None,
                "request_t_ms": round(phase.get("timeOrigin", 0) + request, 3) if request else None,
                "first_byte_t_ms": round(phase.get("timeOrigin", 0) + response, 3) if response else None,
                "complete_ms": round(entry["duration"], 3) if entry else None,
                "origin_write_ms": round((server["end_ns"] - server["begin_ns"]) / 1e6, 3) if server else None,
                "origin_start_t_ms": round(server["begin_ns"] / 1e6, 3) if server else None,
                "bytes_exact": validity})
        phase_rows = [row for row in rows if row["phase"] == name]
        asset_wait = [row["wait_ms"] for row in phase_rows[1:] if row["wait_ms"] is not None]
        asset_end = [row["start_t_ms"] + row["complete_ms"] for row in phase_rows[1:]
                     if row["complete_ms"] is not None]
        summaries.append({"phase": name, "assets_exact": page_exact, "document_first_byte_ms": phase_rows[0]["first_byte_ms"],
                          "document_wait_ms": phase_rows[0]["wait_ms"], "asset_wait_median_ms": round(median(asset_wait), 3)
                          if asset_wait else None, "asset_wait_max_ms": max(asset_wait, default=None),
                          "document_to_all_assets_ms": round(max(asset_end) - phase["timeOrigin"], 3)
                          if asset_end else None, "error": phase.get("error")})
    return rows, summaries


def load_trace(root, epoch, clock):
    rows = []
    sessions = {}
    for role in ("client", "server"):
        log = root / (role + "-xray.log")
        if not log.exists():
            continue
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            if "xdrive timing " not in line:
                continue
            fields = dict(re.findall(r"(\w+)=([^\s]+)", line.split("xdrive timing ", 1)[1]))
            stage = fields.get("stage")
            if stage not in STAGES or "at" not in fields:
                continue
            pub = fields.get("pub", "")
            match = re.fullmatch(r"(data|seq|read):(\d+)", pub)
            slot = fields.get("slot", "").split("~")
            session = sessions.setdefault(slot[1], len(sessions) + 1) if len(slot) >= 3 and slot[0] == "streams" else None
            direction = slot[2] if len(slot) >= 3 and slot[2] in {"c2s", "s2c"} else None
            row = {"t_ms": round(ms_iso(fields["at"]) - epoch - clock_offset(clock, role), 3),
                   "role": role, "session": session, "direction": direction, "stage": stage,
                   "publication": match[1] if match else None, "sequence": int(match[2]) if match else None,
                   "request": fields.get("request"), "kind": fields.get("op"), "method": fields.get("method"),
                   "status": fields.get("status"), "head": fields.get("head"),
                   "listed": fields.get("listed"), "media": fields.get("media"),
                   "bytes": fields.get("bytes"), "verified_ahead": fields.get("verified_ahead")}
            for column, key in {"wall_gap_ms": "wall_gap", "admission_ms": "admit", "lookahead_ms": "lookahead_wait",
                                "permits_ms": "permit_wait", "oauth_ms": "oauth_gate_wait", "connection_ms": "conn_after",
                                "first_byte_ms": "first_byte_after", "headers_ms": "headers", "consume_ms": "consume"}.items():
                row[column] = go_ms(fields.get(key))
            rows.append(row)
    return sorted(rows, key=lambda row: row["t_ms"])


def write_csv(path, columns, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, columns, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def destinations(root):
    text = (root / "server-xray.log").read_text(encoding="utf-8", errors="replace")
    addresses = re.findall(r"\baccepted tcp:(\S+)", text)
    return {"loopback": sum(value.startswith("127.0.0.1:") for value in addresses),
            "other": sum(not value.startswith("127.0.0.1:") for value in addresses)}


def path_timing(trace):
    result = {}
    for head in ("true", "false"):
        gets = [row for row in trace if row["stage"] == "http" and row["kind"] == "window_get" and row["head"] == head]
        result["head" if head == "true" else "lookahead"] = {
            "count": len(gets),
            **{name + "_median": round(median(values), 3) for name in ("admission_ms", "lookahead_ms", "headers_ms")
               if (values := [row[name] for row in gets if row[name] is not None])},
        }
    result["head_gap_events"] = sum(row["stage"] == "window_head_gap" for row in trace)
    result["head_stale_responses"] = sum(
        row["kind"] == "window_get" and row["head"] == "true" and bool(row["media"])
        and row["media"].startswith(("read:", "data:"))
        and row["media"] != f"data:{row['sequence']}" for row in trace)
    return result


def rolling(times, width_ms):
    window = deque()
    peak = 0
    for when in sorted(times):
        while window and when - window[0] >= width_ms:
            window.popleft()
        window.append(when)
        peak = max(peak, len(window))
    return peak


def api_starts(trace, active):
    by_scope = {}
    for scope in ("client", "server", "both"):
        reads = [row["t_ms"] for row in trace if row["stage"] == "http_dispatch" and row["kind"] == "window_get"
                 and row["method"] == "GET" and (scope == "both" or row["role"] == scope)]
        by_scope[scope] = {"media_get_starts": len(reads), "first_60s": sum(0 <= t < 60000 for t in reads),
                           "peak_1s": rolling(reads, 1000), "peak_60s": rolling(reads, 60000),
                           "loaded_navigation": sum(active[0] <= t <= active[1] for t in reads) if active else None}
    return by_scope


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    root = args.run
    read = lambda name: json.loads((root / (name + ".json")).read_text())
    direct, drive, receipt = (read(name) for name in ("direct", "drive", "run"))
    origin = {row["path"]: row for line in (root / "server-origin.log").read_text().splitlines()
              if line.startswith("{") for row in [json.loads(line)]}
    requests, phases = build_requests(direct, drive, origin)
    epoch = next(row["start_t_ms"] for row in requests if row["phase"] == "cold" and row["start_t_ms"])
    clock = clock_samples(root)
    for row in requests:
        for column in ("start_t_ms", "request_t_ms", "first_byte_t_ms", "origin_start_t_ms"):
            if row[column] is not None:
                offset = clock_offset(clock, "server") if column == "origin_start_t_ms" else 0
                row[column] = round(row[column] - epoch - offset, 3)
    write_csv(args.output / "requests.csv", tuple(requests[0]), requests)
    trace = load_trace(root, epoch, clock)
    write_csv(args.output / "drive-timing.csv", TRACE_COLUMNS, trace)
    downloads = [dict(index=row["index"], bytes=row["bytes"], exact=exact(row, 16 << 20, row["index"]),
                      duration_ms=row["end"] - row["start"]) for row in drive.get("bulk") or []]
    overlap = drive.get("overlap")
    active = (overlap["pageStart"] - epoch, overlap["pageEnd"] - epoch) if overlap else None
    if overlap:
        overlap = {"first_to_last_ms": overlap["pageEnd"] - overlap["pageStart"],
                   "advanced_bytes": [end["bytes"] - start["bytes"]
                                      for start, end in zip(overlap["before"], overlap["after"])],
                   "finished_before_page_end": [bool(end.get("end")) for end in overlap["after"]]}
    targets = destinations(root)
    snapshots_file = root / "snapshots.jsonl"
    snapshots = []
    if snapshots_file.exists():
        for line in snapshots_file.read_text(encoding="utf-8").splitlines():
            snap = json.loads(line)
            snapshots.append({"start_t_ms": round(snap["local_at_ns"] / 1e6 - epoch, 3), **snap["drive"]})
        (args.output / "drive-snapshots.json").write_text(json.dumps(snapshots, indent=2) + "\n", encoding="utf-8")
    report = {**receipt, "chrome": drive["version"], "phases": phases, "bulk": downloads,
              "overlap": overlap, "clock": clock, "drive_error": drive.get("error"),
              "server_targets": targets, "drive_path_timing": path_timing(trace),
              "media_get_starts": api_starts(trace, active), "drive_snapshot_count": len(snapshots),
              "logged_http_statuses": dict(sorted(Counter(
                  row["status"] for row in trace if row["stage"] == "http").items()))}
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if all((tuple(p["phase"] for p in phases) == PHASES,
                     all(p["assets_exact"] == 8 for p in phases),
                     len(downloads) == 2, all(row["exact"] for row in downloads),
                     overlap and all(value > 0 for value in overlap["advanced_bytes"]),
                     targets["loopback"] > 0 and targets["other"] == 0,
                     receipt.get("completed"), not drive.get("error"))) else 1


if __name__ == "__main__":
    raise SystemExit(main())
