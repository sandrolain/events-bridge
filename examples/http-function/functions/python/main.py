"""The Python function of the example."""

import hashlib
import hmac
import json
import os
import signal
import socketserver
import threading
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlsplit

# Edit, commit and push to deploy a new version.
VERSION = "v1"

# A secret of the function, set with the `env` option. Use it, never print it.
SECRET = os.environ["FUNCTION_SECRET"].encode()


class Handler(BaseHTTPRequestHandler):
    timeout = 30  # seconds: an idle connection cannot delay the stop

    def do_POST(self):
        url = urlsplit(self.path)
        if url.path != "/":
            self.send_error(404)
            return
        # Eb-Metadata is a JSON object. For an HTTP event it has the method and path of the request.
        metadata = json.loads(self.headers.get("Eb-Metadata", "{}"))
        data = self.rfile.read(int(self.headers.get("Content-Length", 0)))  # the event data
        name = parse_qs(url.query).get("name", ["world"])[0]
        greeting = f"Hello {name} from Python {VERSION} ({metadata.get('method')} {metadata.get('path')}). Data: "
        message = greeting.encode() + data
        signature = hmac.new(SECRET, message, hashlib.sha256).hexdigest()[:16]
        # The answer becomes the new event data.
        answer = message + f"\nSignature: {signature}\n".encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *args):
        pass  # no line for each request


class Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = False  # server_close() waits for the running requests
    request_queue_size = 128


def main():
    with Server(os.environ["SOCKET"], Handler) as server:
        # The process is PID 1, which ignores SIGTERM unless it handles it.
        # shutdown() blocks until serve_forever() returns, so it runs in another thread.
        signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
        server.serve_forever()


main()
