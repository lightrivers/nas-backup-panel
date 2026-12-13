import os
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RANGE_RE = re.compile(r"^bytes=(\d+)-")
TOTAL_BYTES = 2 * 1024 * 1024 * 1024
BLOCK_SIZE = 1024 * 1024


class RangeServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self):
        self.block = os.urandom(BLOCK_SIZE)
        self.bytes_served = 0
        self._count_lock = threading.Lock()
        super().__init__(("127.0.0.1", 0), RangeHandler)

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_address[1]}/data.bin"

    def add_bytes(self, count):
        with self._count_lock:
            self.bytes_served += count


class RangeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: RangeServer

    def log_message(self, _format, *args):
        return

    def do_GET(self):
        start = 0
        ranged = False
        header = self.headers.get("Range", "")
        match = RANGE_RE.match(header)
        if match:
            start = int(match.group(1))
            ranged = True
        if start < 0 or start >= TOTAL_BYTES:
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{TOTAL_BYTES}")
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()
            return

        length = TOTAL_BYTES - start
        self.send_response(206 if ranged else 200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if ranged:
            self.send_header(
                "Content-Range", f"bytes {start}-{TOTAL_BYTES - 1}/{TOTAL_BYTES}"
            )
        self.send_header("Connection", "close")
        self.end_headers()

        block = self.server.block
        offset = start % len(block)
        remaining = length
        try:
            while remaining > 0:
                piece = block[offset : offset + 256 * 1024]
                if not piece:
                    offset = 0
                    continue
                if len(piece) > remaining:
                    piece = piece[:remaining]
                self.wfile.write(piece)
                self.wfile.flush()
                self.server.add_bytes(len(piece))
                remaining -= len(piece)
                offset += len(piece)
                if offset >= len(block):
                    offset = 0
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass


class LocalServer:
    def __init__(self):
        self.server = RangeServer()
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )

    def __enter__(self):
        self.thread.start()
        return self.server

    def __exit__(self, exc_type, exc, tb):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        return False
