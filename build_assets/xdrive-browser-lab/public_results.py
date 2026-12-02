"""Export browser observations and native Drive evidence for a public-site run."""
import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import re
from statistics import median
from urllib.parse import urlsplit

from analyze import TRACE_COLUMNS, go_ms, load_trace, write_csv


def allowed(host, suffixes):
    return any(host == suffix or host.endswith("." + suffix) for suffix in suffixes)


def page_labels(suite):
    origins = {}
    visits = Counter()
    labels = {}
    for target in suite["pages"]:
        origin = urlsplit(target["url"]).hostname
        number = origins.setdefault(origin, len(origins) + 1)
        visits[origin] += 1
        labels[target["label"]] = (f"site-{number}-page-{visits[origin]}", origin)
    return labels


def browser_rows(browser, suite, labels, epoch):
    pages = []
    for row in browser["phases"]:
        nav = row.get("nav") or {}
        network = row.get("network", [])
        scoped = [req for req in network if allowed(req["host"], suite["allowed_domains"])]
        failed = [req for req in scoped if req.get("failed") or req.get("status", 0) >= 400]
        after_load = [req["start"] + req["endMs"] - row["timeOrigin"] for req in scoped
                      if "start" in req and "endMs" in req and "timeOrigin" in row]
        complete = row.get("ready") == "complete" and nav.get("loadEventEnd", 0) > 0
        correct = nav.get("responseStatus") == 200 and complete and not row.get("navigationError")
        pages.append({
            "label": labels[row["label"]][0], "complete": correct,
            "status": nav.get("responseStatus"),
            "error": ("timeout" if "75 s" in row.get("error", "") else "navigation_failed")
            if row.get("error") or row.get("navigationError") else None,
            "connect_ms": round(nav["connectEnd"] - nav["connectStart"], 3) if nav else None,
            "request_wait_ms": round(nav["responseStart"] - nav["requestStart"], 3)
            if nav.get("responseStart") and nav.get("requestStart") else None,
            "first_byte_ms": nav.get("responseStart") or None,
            "dom_ready_ms": nav.get("domContentLoadedEventEnd") or None,
            "loaded_ms": nav.get("loadEventEnd") or None,
            "first_contentful_paint_ms": row.get("content", {}).get("firstContentfulPaint", row.get("firstContentfulPaint")),
            "document_bytes": nav.get("encodedBodySize"), "network_bytes": sum(req.get("bytes", 0) for req in scoped),
            "scoped_requests": len(scoped), "scoped_failures": len(failed),
            "scoped_pending": sum("bytes" not in req and not req.get("failed") for req in scoped),
            "cached_requests": sum(bool(req.get("cache") or req.get("diskCache") or req.get("serviceWorker")) for req in scoped),
            "last_observed_resource_end_ms": round(max(after_load), 3) if after_load else None,
            "outside_scope_requests": len(network) - len(scoped), "scroll_px": row.get("scrollY"),
            "heading_seen": row.get("content", {}).get("heading"),
            "body_text_length": row.get("content", {}).get("textLength"),
            "visible_images": row.get("content", {}).get("visible"),
            "visible_decoded_images": row.get("content", {}).get("visibleDecoded"),
            "next_hop_protocol": nav.get("nextHopProtocol"), "run_start_ms": row["started"] - epoch,
            "run_end_ms": row["finished"] - epoch,
        })
    return pages


def browser_resources(browser, suite, labels):
    rows = []
    for page in browser["phases"]:
        label, origin = labels[page["label"]]
        for req in page.get("network", []):
            if not allowed(req["host"], suite["allowed_domains"]):
                continue
            measured = "start" in req and "timeOrigin" in page
            rows.append({"label": label, "origin": "page" if req["host"] == origin else "auxiliary",
                         "type": req.get("type"), "status": req.get("status"), "protocol": req.get("proto"),
                         "failed": bool(req.get("failed")),
                         "cached": bool(req.get("cache") or req.get("diskCache") or req.get("serviceWorker")),
                         "bytes": req.get("bytes"), "decoded_bytes": req.get("decodedBytes"),
                         "start_ms": round(req["start"] - page["timeOrigin"], 3) if measured else None,
                         "first_byte_elapsed_ms": round(req["responseMs"], 3) if "responseMs" in req else None,
                         "end_elapsed_ms": round(req["endMs"], 3) if "endMs" in req else None})
    return rows


def drive_trace(root):
    roles = {}
    for peer in ("client", "server"):
        log = root / (peer + "-xray.log")
        if not log.exists():
            continue
        structured = Counter()
        statuses = Counter()
        legacy = Counter()
        headers = {"head_media": [], "lookahead_media": [], "legacy_media_span": []}
        cooldown = 0
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            if "xdrive timing " in line:
                fields = dict(re.findall(r"(\w+)=([^\s]+)", line.split("xdrive timing ", 1)[1]))
                if fields.get("stage") == "http_dispatch":
                    structured[(fields.get("op"), fields.get("method"))] += 1
                elif fields.get("stage") == "http" and "status" in fields:
                    statuses[fields["status"]] += 1
                    if fields.get("op") == "window_get" and fields.get("headers"):
                        value = go_ms(fields["headers"])
                        if value is not None:
                            headers["head_media" if fields.get("head") == "true" else "lookahead_media"].append(value)
            if (span := re.search(r"xdrive span seq -?\d+ blocks \d+\s*-\s*\d+ status (\d+)", line)):
                legacy[span[1]] += 1
                if (duration := re.search(r" headers (\S+)", line)) and (value := go_ms(duration[1])) is not None:
                    headers["legacy_media_span"].append(value)
            cooldown += "xdrive cooldown" in line
        roles[peer] = {
            "structured_media_get_starts": structured.get(("window_get", "GET"), 0) if structured else None,
            "structured_http_statuses": dict(sorted(statuses.items())),
            "legacy_successful_span_statuses": dict(sorted(legacy.items())), "cooldown_events": cooldown,
            "median_wait_for_headers_ms": {key: round(median(values), 3) for key, values in headers.items() if values},
        }
    return roles


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--suite", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    read = lambda name: json.loads((args.run / (name + ".json")).read_text(encoding="utf-8"))
    receipt, browser = read("run"), read("public")
    suite = json.loads(args.suite.read_text(encoding="utf-8"))
    labels = page_labels(suite)
    epoch = browser["phases"][0]["started"] if browser["phases"] else 0
    pages = browser_rows(browser, suite, labels, epoch)
    snapshot_file = args.run / "snapshots.jsonl"
    snapshots = [
        {"run_start_ms": round(row["local_at_ns"] / 1e6 - epoch, 3), "state": "observer_error",
         **{key: value for key, value in row["drive"].items() if key != "error"}}
        for line in snapshot_file.read_text(encoding="utf-8").splitlines() if line
        for row in [json.loads(line)]
    ] if snapshot_file.exists() else []
    result = {
        **{key: value for key, value in receipt.items() if key not in {"public_suite", "error"}},
        "chrome": browser["version"], "browser_error": bool(browser.get("error")),
        "pages": pages, "drive_trace": drive_trace(args.run), "drive_snapshots": snapshots,
    }
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    if pages:
        trace = load_trace(args.run, epoch, None)
        if trace:
            write_csv(args.output / "xray-timing.csv", TRACE_COLUMNS, trace)
    for name, rows in (("navigation.csv", pages), ("resources.csv", browser_resources(browser, suite, labels))):
        if not rows:
            continue
        with (args.output / name).open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    print(json.dumps(result, indent=2))
    return 0 if [row["label"] for row in pages] == [label for label, _ in labels.values()] and all(
        row["complete"] for row in pages) else 1


if __name__ == "__main__":
    raise SystemExit(main())
