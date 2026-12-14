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

HANDOVER_REF = "NOC-5332"


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, report_path: str, static_dir: str, **kwargs):
        self.report_path = report_path
        self.static_dir = static_dir
        super().__init__(*args, **kwargs)

    def do_GET(self):
        clean = self.path.split("?", 1)[0]
        if clean == "/" or clean == "/index.html":
            self.path = "/static/index.html"
            return super().do_GET()
        if clean == "/report.json":
            return self.serve_report()
        # API/JSON routes must return JSON with handover_ref.
        if clean.startswith("/api") or clean.endswith(".json"):
            return self._json_error(404, "Not found")
        return super().do_GET()

    def serve_report(self):
        try:
            with open(self.report_path, "rb") as f:
                data = f.read()
            # Ensure the served JSON document includes handover_ref.
            # (report.json is generated with it; this is a defensive check.)
            try:
                obj = json.loads(data)
                if isinstance(obj, dict) and "handover_ref" not in obj:
                    obj["handover_ref"] = HANDOVER_REF
                    data = json.dumps(obj).encode("utf-8")
            except Exception:
                pass
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
        except FileNotFoundError:
            self._json_error(404, "report.json not found. Run run.py first.")

    def _json_error(self, code: int, message: str) -> None:
        payload = json.dumps({"handover_ref": HANDOVER_REF, "error": message}).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt, *args):
        # Tolerate both request-log args (method,path,protocol) and send_error args (code,message).
        try:
            message = fmt % args
        except Exception:
            message = fmt
        sys.stdout.write(f"[console] {message}\n")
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
