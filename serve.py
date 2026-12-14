"""
Tiny static server for the Night Shift Handover console.

Serves:
  /            -> static/index.html
  /report.json -> the generated report
  /static/...  -> static assets

No dependencies beyond stdlib. Binds to 0.0.0.0 so the preview works.
"""

from __future__ import annotations

import json
import os
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from functools import partial


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, report_path: str, static_dir: str, **kwargs):
        self.report_path = report_path
        self.static_dir = static_dir
        super().__init__(*args, **kwargs)

    def do_GET(self):
        if self.path == "/" or self.path == "/index.html":
            self.path = "/static/index.html"
        if self.path == "/report.json":
            return self.serve_report()
        # Serve from static dir for /static/*, else from cwd
        return super().do_GET()

    def serve_report(self):
        try:
            with open(self.report_path, "rb") as f:
                data = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
        except FileNotFoundError:
            msg = json.dumps({"handover_ref": "NOC-5332", "error": "report.json not found. Run run.py first."}).encode()
            self.send_response(404)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            self.wfile.write(msg)

    def log_message(self, fmt, *args):
        sys.stdout.write(f"[console] {args[0]} {args[1]} {args[2]}\n")
        sys.stdout.flush()

    def end_headers(self):
        # Allow local dev convenience
        self.send_header("Access-Control-Allow-Origin", "*")
        super().end_headers()


def serve(report_path: str = "report.json", port: int = 8000, host: str = "0.0.0.0") -> None:
    static_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
    # Serve files relative to the project directory (so /static/... resolves)
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    handler = partial(Handler, report_path=os.path.abspath(report_path), static_dir=static_dir)
    server = ThreadingHTTPServer((host, port), handler)
    print(f"Console running at http://{host}:{port}")
    print(f"Report: {os.path.abspath(report_path)}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
