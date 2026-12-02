"""Local deterministic HTTPS origin for the XDrive browser experiment."""
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socket
import ssl
import sys
import time
from urllib.parse import urlsplit

PAGE = b"""<!doctype html><meta charset="utf-8"><title>XDrive test page</title>
<link rel="icon" href="data:,"><h1>XDrive test page</h1>
<script>
const phase = location.pathname.split('/').pop();
window.pageResult = Promise.all(Array.from({length: 8}, async (_, index) => {
  const localStart = performance.now();
  const url = '/asset/' + phase + '/' + index;
  try {
    const response = await fetch(url);
    const bytes = await response.arrayBuffer();
    const hash = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)),
                            b => b.toString(16).padStart(2, '0')).join('');
    return {path: url, status: response.status, size: bytes.byteLength, hash, localStart};
  } catch (error) {
    return {path: url, error: String(error), localStart};
  }
}));
</script>"""
BLOCK = bytes(range(256))


def payload(size, seed):
    pattern = BLOCK[seed:] + BLOCK[:seed]
    return (pattern * ((size + 255) // 256))[:size]


class Origin(ThreadingHTTPServer):
    daemon_threads = True

    def get_request(self):
        client, address = self.socket.accept()
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return client, address


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        parts = path.split("/")
        if parts[1] == "page" and len(parts) == 3:
            body, content_type, paced = PAGE, "text/html; charset=utf-8", False
        elif parts[1] == "idle":
            body, content_type, paced = b"<!doctype html><title>Bulk driver</title><link rel=icon href=data:,>", "text/html", False
        elif parts[1] in ("asset", "bulk") and len(parts) == 4 and parts[3].isdigit():
            index = int(parts[3])
            if not 0 <= index < 8:
                self.send_error(404)
                return
            paced = parts[1] == "bulk"
            size = (16 << 20) if paced else (4 + index * 6) << 10
            body, content_type = payload(size, index), "application/octet-stream"
        else:
            self.send_error(404)
            return
        started = time.time_ns()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        done = False
        sent = 0
        try:
            if paced:
                for offset in range(0, len(body), 65536):
                    chunk = body[offset:offset + 65536]
                    self.wfile.write(chunk)
                    sent += len(chunk)
                    time.sleep(0.04)
            else:
                self.wfile.write(body)
                sent = len(body)
            done = True
        except (BrokenPipeError, ConnectionResetError, ssl.SSLError):
            pass
        finally:
            print(json.dumps({"path": path, "begin_ns": started, "end_ns": time.time_ns(),
                              "sent": sent, "done": done}), flush=True)


if __name__ == "__main__":
    port, cert, key = sys.argv[1:]
    server = Origin(("127.0.0.1", int(port)), Handler)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
