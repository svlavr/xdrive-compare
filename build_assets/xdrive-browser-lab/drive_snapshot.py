"""Take independent, anonymized Drive API snapshots for a running browser test."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import time
from drive_folder import DriveRunFolder, ExperimentError, FOLDER_TYPE, ID_PATTERN, load_private_settings


def drive_sample(api, token, active_after, known):
    start = time.monotonic()
    if not known:
        rows = api.api("find recent benchmark folders", token, params={
            "q": f"'{api.parent}' in parents and trashed = false and mimeType = '{FOLDER_TYPE}' "
                 "and name contains 'XDrive Live AB '",
            "fields": "nextPageToken,files(id,createdTime,name,parents,trashed)",
            "pageSize": 100, "orderBy": "createdTime desc",
        })
        matches = [f for f in rows.get("files", []) if f["name"].startswith("XDrive Live AB ")
                   and f.get("parents") == [api.parent] and ID_PATTERN.fullmatch(f.get("id", ""))
                   and datetime.fromisoformat(f["createdTime"].replace("Z", "+00:00")).timestamp() >= active_after]
        if len(matches) != 1:
            return {"state": "no_unique_recent_folder"}, None
        known = matches[0]["id"]
    request_start = time.monotonic()
    collection = api.api("observe benchmark slots", token, params={
        "q": f"'{known}' in parents and trashed = false", "fields": "nextPageToken,files(size,description)",
        "pageSize": 1000,
    })
    files = collection.get("files", [])
    groups = {}
    for item in files:
        tag = item.get("description", "").split(":", 1)[0]
        tag = tag if tag in {"data", "read", "pad"} else "other"
        group = groups.setdefault(tag, {"count": 0, "bytes": 0})
        group["count"] += 1
        group["bytes"] += int(item.get("size", 0))
    return {"state": "ok", "http_status": 200, "list_ms": round((time.monotonic() - request_start)*1000, 2),
            "total_ms": round((time.monotonic() - start)*1000, 2), "visible_files": len(files),
            "has_next_page": bool(collection.get("nextPageToken")), "by_description": groups}, known



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oauth", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--interval", type=float, default=6)
    args = parser.parse_args()
    direct = args.run_dir / "direct.json"
    since = (direct.stat().st_mtime if direct.exists() else args.run_dir.stat().st_ctime) - 120
    api = DriveRunFolder(*load_private_settings(args.oauth))
    known = None
    token = api.get_token()
    with (args.run_dir / "snapshots.jsonl").open("x", encoding="utf-8") as file:
        for index in range(args.count):
            begin = time.time_ns()
            try:
                result, known = drive_sample(api, token, since, known)
            except ExperimentError as error:
                result = {"error": str(error)}
            file.write(json.dumps({"local_at_ns": begin, "local_done_ns": time.time_ns(),
                                   "drive": result}, separators=(",", ":")) + "\n")
            file.flush()
            if index + 1 < args.count:
                time.sleep(args.interval)


if __name__ == "__main__":
    main()
