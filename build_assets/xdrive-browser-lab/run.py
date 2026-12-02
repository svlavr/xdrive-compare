"""Run one Chrome baseline over two authorized VPSs and Google Drive."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import re
import shlex
import socket
import subprocess
import time
import uuid

from drive_folder import DriveRunFolder, ExperimentError, load_private_settings

TOOLS = Path(__file__).resolve().parent
INSTALL = "/root/xdrive-browser-lab"
SSH_FLAGS = ["-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectTimeout=7",
             "-o", "StrictHostKeyChecking=yes"]


def run(argv, *, data=None, timeout=30):
    proc = subprocess.run(argv, input=data, capture_output=True, timeout=timeout)
    if proc.returncode:
        # Remote output can contain private config information.
        raise ExperimentError(f"{Path(argv[0]).name} exited with status {proc.returncode}")
    return proc.stdout


class Peer:
    def __init__(self, address, key, known_hosts, root):
        self.address, self.root = address, root
        self.ssh = ["ssh", "-T", "-i", str(key), *SSH_FLAGS, "-o", f"UserKnownHostsFile={known_hosts}"]

    def shell(self, command, *, data=None, timeout=30):
        return run([*self.ssh, self.address, command], data=data, timeout=timeout)

    def cli(self, *args, data=None, timeout=30):
        return self.shell(shlex.join(["python3", INSTALL + "/peer.py", args[0], self.root, *args[1:]]),
                          data=data, timeout=timeout)

    def prepare(self, binary, digest):
        self.shell(f"install -d -m 700 {INSTALL}")
        for script in ("peer.py", "origin.py"):
            code = (TOOLS / script).read_bytes()
            target = INSTALL + "/" + script
            temporary = target + "." + self.root.rsplit("-", 1)[1]
            self.shell(f"umask 077; cat > {temporary} && chmod 700 {temporary} && mv -f {temporary} {target}",
                       data=code)
            checksum = self.shell(f"sha256sum {target}").decode().split()[0]
            if checksum != sha256(code).hexdigest():
                raise ExperimentError("installed VPS script failed checksum verification")
        self.cli("init")
        self.shell(f"umask 077; cat > {self.root}/xray && chmod 700 {self.root}/xray", data=binary, timeout=90)
        if self.shell(f"sha256sum {self.root}/xray").decode().split()[0] != digest:
            raise ExperimentError("uploaded Xray binary failed checksum verification")

    def free_ports(self, count):
        command = """import socket, sys
sockets = [socket.socket() for _ in range(int(sys.argv[1]))]
for sock in sockets:
    sock.bind(('127.0.0.1', 0))
    print(sock.getsockname()[1])
"""
        return tuple(map(int, self.shell(shlex.join(["python3", "-c", command, str(count)])).split()))

    def wait_port(self, port):
        command = """import socket,sys,time
for _ in range(60):
    try:
        socket.create_connection(('127.0.0.1', int(sys.argv[1])), 0.3).close()
        break
    except OSError:
        time.sleep(0.1)
else:
    raise SystemExit(1)
"""
        self.shell(shlex.join(["python3", "-c", command, str(port)]))

    def stop_fetch(self, folder, role):
        self.cli("stop")
        for log in ("xray", "origin"):
            file = f"{self.root}/{log}.log"
            data = self.shell(f"if test -f {file}; then cat {file}; fi", timeout=40)
            if data:
                (folder / f"{role}-{log}.log").write_bytes(data)
        # Exact run-owned files only. The installed benchmark scripts remain available.
        files = [self.root + "/" + x for x in ("xray", "xray.log", "xray.pid", "origin.log", "origin.pid",
                                               "cert.pem", "tls.key")]
        self.shell("rm -f -- " + " ".join(files) + f" && rmdir -- {self.root}")

    def forward(self, remote_port, stack):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            local_port = sock.getsockname()[1]
        args = [*self.ssh, "-N", "-o", "ExitOnForwardFailure=yes",
                "-L", f"127.0.0.1:{local_port}:127.0.0.1:{remote_port}", self.address]
        proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        stack.callback(stop_forward, proc)
        for _ in range(50):
            if proc.poll() is not None:
                raise ExperimentError("loopback SSH forward exited")
            try:
                with socket.create_connection(("127.0.0.1", local_port), timeout=0.2):
                    return local_port
            except OSError:
                time.sleep(0.1)
        raise ExperimentError("loopback SSH forward did not open")


def stop_forward(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def configs(client, folder, socks, vless, target_rule):
    pair = client.shell(client.root + "/xray vlessenc").decode()
    keys = [re.search(r'"' + name + r'":\s*"([^"]+)"', pair) for name in ("encryption", "decryption")]
    if not all(keys):
        raise ExperimentError("built Xray did not produce both VLESS settings")
    enc, dec = (item[1] for item in keys)
    identity = str(uuid.uuid4())
    settings = {"service": "google-drive", "remoteFolder": folder.folder_id,
                "secrets": folder.credentials, "concurrency": 4, "flushIntervalMs": 100,
                "segmentBytes": 2 << 20, "pollIntervalMs": 250,
                "maxPollIntervalMs": 1000, "eagerWindowMs": 30000}
    stream = {"network": "xdrive", "xdriveSettings": settings}
    log = {"loglevel": "debug"}
    return (
        {"log": log,
         "inbounds": [{"protocol": "socks", "listen": "127.0.0.1", "port": socks}],
         "routing": {"rules": [
             {**target_rule, "outboundTag": "drive"},
             {"network": "tcp,udp", "outboundTag": "block"},
         ]},
         "outbounds": [{"protocol": "vless", "settings": {"address": "127.0.0.1", "port": vless,
                        "id": identity, "encryption": enc}, "mux": {"enabled": True, "concurrency": 128},
                        "tag": "drive", "streamSettings": dict(stream, address="www.googleapis.com", port=443)},
                       {"protocol": "blackhole", "tag": "block"}]},
        {"log": log,
         "inbounds": [{"protocol": "vless", "listen": "127.0.0.1", "port": vless,
                       "settings": {"clients": [{"id": identity}], "decryption": dec}, "streamSettings": stream}],
         "outbounds": [{"protocol": "freedom", "settings": {"finalRules": [{"action": "allow"}]}}]},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("key", "known-hosts", "oauth", "binary", "chrome", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("client", "server", "source"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--public-sites", type=Path, help="JSON suite of public HTTPS pages and allowed domains")
    args = parser.parse_args()
    suite = json.loads(args.public_sites.read_text(encoding="utf-8")) if args.public_sites else None
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    root = "/var/tmp/xdrive-browser-" + uuid.uuid4().hex[:12]
    peers = {role: Peer(getattr(args, role), args.key, args.known_hosts, root)
             for role in ("client", "server")}
    client, server = peers.values()
    binary = args.binary.read_bytes()
    receipt = {"source": args.source, "binary_sha256": sha256(binary).hexdigest(),
               "scripts_sha256": {file: sha256((TOOLS / file).read_bytes()).hexdigest()
                                  for file in ("peer.py", "origin.py", "browser.mjs")},
               "cleanup": {}, "completed": False}
    folder = DriveRunFolder(*load_private_settings(args.oauth))
    prepared = set()
    with ExitStack() as stack:
        try:
            with ThreadPoolExecutor(2) as pool:
                tasks = {role: pool.submit(peer.prepare, binary, receipt["binary_sha256"])
                         for role, peer in peers.items()}
                first_error = None
                for role, task in tasks.items():
                    try:
                        task.result()
                        prepared.add(role)
                    except (ExperimentError, subprocess.SubprocessError) as error:
                        first_error = error
                if first_error:
                    raise first_error
            print("Both VPS scripts and binary verified", flush=True)
            folder.create()
            print("Dedicated Drive folder created", flush=True)
            socks, = client.free_ports(1)
            browser = ["node", str(TOOLS / "browser.mjs"), str(args.chrome), str(args.output)]
            if suite:
                vless, = server.free_ports(1)
                origin, pin = "-", "-"
                target_rule = {"domain": ["domain:" + value for value in suite["allowed_domains"]], "port": "443"}
                receipt["public_suite"] = args.public_sites.name
            else:
                origin, vless = server.free_ports(2)
                pin = server.cli("origin", str(origin)).decode().strip()
                server.wait_port(origin)
                direct_port = server.forward(origin, stack)
                run([*browser, str(direct_port), pin, "-", "direct"], timeout=105)
                print("Direct Chrome control captured", flush=True)
                target_rule = {"ip": ["127.0.0.1/32"], "port": str(origin)}
            client_config, server_config = configs(client, folder, socks, vless, target_rule)
            server.cli("xray", data=json.dumps(server_config).encode())
            client.cli("xray", data=json.dumps(client_config).encode())
            client.wait_port(socks)
            socks_port = client.forward(socks, stack)
            print("Chrome is measuring the live XDrive session", flush=True)
            mode = "public" if suite else "drive"
            extra = [str(args.public_sites.resolve())] if suite else []
            run([*browser, str(origin), pin, str(socks_port), mode, *extra], timeout=390 if suite else 330)
            drive = json.loads((args.output / (mode + ".json")).read_text())
            receipt["completed"] = not (drive.get("error") or any(
                p.get("error") or p.get("navigationError") for p in drive["phases"]))
        except ExperimentError as error:
            receipt["error"] = str(error)
        except Exception as error:
            receipt["error"] = type(error).__name__
        finally:
            for role in ("client", "server"):
                if role not in prepared:
                    continue
                try:
                    peers[role].stop_fetch(args.output, role)
                    receipt["cleanup"][role] = "stopped_and_workspace_removed"
                except Exception:
                    receipt["cleanup"][role] = "unconfirmed"
            if not any(state == "unconfirmed" for state in receipt["cleanup"].values()):
                try:
                    state = folder.cleanup()["state"]
                    receipt["cleanup"]["drive"] = state
                except (ExperimentError, OSError):
                    receipt["cleanup"]["drive"] = "unconfirmed"
            (args.output / "run.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(receipt), flush=True)
    return 0 if receipt["completed"] and receipt["cleanup"].get("drive") == "verified_trashed" and all(
        state != "unconfirmed" for state in receipt["cleanup"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
