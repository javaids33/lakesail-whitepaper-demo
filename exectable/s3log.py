"""Keeps the object store's own audit log, the local stand-in for CloudTrail data events.

MinIO posts one JSON entry per S3 call. This process only writes them down. It shares no
code with the dispatcher or the runner, so its file is an independent witness.

    python -m exectable.s3log <file>
"""
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock


def main() -> None:
    path, lock = sys.argv[1], Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            with lock, open(path, "ab") as f:
                f.write(body.replace(b"\n", b" ").strip() + b"\n")
            self.send_response(200)
            self.end_headers()

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()

        do_GET = do_HEAD

        def log_message(self, *args) -> None:
            pass

    ThreadingHTTPServer(("0.0.0.0", 8092), Handler).serve_forever()


if __name__ == "__main__":
    main()
