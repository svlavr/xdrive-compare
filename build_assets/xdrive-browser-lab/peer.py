"""Start, inspect and stop owned browser-lab processes on a Linux VPS."""
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time


def verify_dir(root):
    root = Path(root)
    if root.parent != Path("/var/tmp") or not re.fullmatch(r"xdrive-browser-[a-f0-9]{12}", root.name):
        raise SystemExit("invalid browser lab run directory")
    if root.is_symlink() or root.resolve() != root:
        raise SystemExit("invalid browser lab run directory")
    return root


def launch(root, name, args, data=None):
    pid_file = root / (name + ".pid")
    if pid_file.exists():
        raise SystemExit("role was already started")
    with (root / (name + ".log")).open("xb") as log:
        proc = subprocess.Popen(
            ["timeout", "-k", "5", "420", *map(str, args)],
            stdin=subprocess.PIPE if data is not None else subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        pid_file.write_text(str(proc.pid))
        if data is not None:
            with proc.stdin:
                proc.stdin.write(data)


def owned(pid, root):
    try:
        return (os.getpgid(pid) == pid
                and str(root).encode() + b"/" in Path(f"/proc/{pid}/cmdline").read_bytes())
    except (OSError, ProcessLookupError):
        return False


def stop(root):
    pids = [int(file.read_text()) for file in root.glob("*.pid")]
    for signum in (signal.SIGTERM, signal.SIGKILL):
        for pid in pids:
            if owned(pid, root):
                try:
                    os.killpg(pid, signum)
                except ProcessLookupError:
                    pass
        until = time.monotonic() + 4
        while any(owned(pid, root) for pid in pids) and time.monotonic() < until:
            time.sleep(0.1)
    if any(owned(pid, root) for pid in pids):
        raise SystemExit("a run process is still alive")
    print("stopped")


def main():
    os.umask(0o077)
    action, path, *args = sys.argv[1:]
    root = verify_dir(path)
    if action == "init":
        root.mkdir(mode=0o700)
    elif action == "xray":
        config = sys.stdin.buffer.read(1 << 20)
        json.loads(config)
        launch(root, "xray", [root / "xray", "run", "-format", "json", "-c", "stdin:"], config)
    elif action == "origin":
        port, = args
        cert, key = root / "cert.pem", root / "tls.key"
        subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048",
                        "-days", "1", "-subj", "/CN=127.0.0.1", "-addext",
                        "subjectAltName=IP:127.0.0.1", "-out", cert, "-keyout", key],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        launch(root, "origin", [sys.executable, Path(__file__).with_name("origin.py"), port, cert, key])
        public = subprocess.check_output(["openssl", "x509", "-in", cert, "-pubkey", "-noout"])
        der = subprocess.check_output(["openssl", "pkey", "-pubin", "-outform", "DER"], input=public)
        from base64 import b64encode
        from hashlib import sha256
        print(b64encode(sha256(der).digest()).decode())
    elif action == "stop":
        stop(root)
    else:
        raise SystemExit("unknown browser lab operation")


if __name__ == "__main__":
    main()
