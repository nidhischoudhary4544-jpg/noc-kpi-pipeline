import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from pipeline import run_pipeline

CACHE = None


def json_payload(data: dict) -> bytes:
    out = {"handover_ref": "NOC-9814"}
    out.update(data)
    return json.dumps(out).encode("utf-8")


class NOCHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/" or path == "/index.html":
            index_path = os.path.join("web", "index.html")
            if not os.path.exists(index_path):
                self.send_error(404, "web/index.html not found")
                return
            with open(index_path, "rb") as f:
                content = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return

        if path == "/api/data":
            body = json_payload(CACHE)
        elif path == "/api/summary":
            body = json_payload({
                "metrics": CACHE["metrics"],
                "benchmark": CACHE["benchmark"],
            })
        elif path == "/api/incidents":
            body = json_payload({"incidents": CACHE["incidents"]})
        elif path == "/api/sleeping":
            body = json_payload({"sleeping_cells": CACHE["sleeping_cells"]})
        else:
            self.send_error(404, "Endpoint not found")
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        print(f"[NOC-API] {self.address_string()} - {format % args}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NOC Console Web Server")
    parser.add_argument("--data-dir", default="data", help="Path to CSV data directory")
    parser.add_argument("--workers", type=int, default=4, help="Number of pipeline workers")
    parser.add_argument("--port", type=int, default=8000, help="HTTP port")
    args = parser.parse_args()

    print(f"Running streaming pipeline with {args.workers} workers...")
    CACHE = run_pipeline(data_dir=args.data_dir, num_workers=args.workers)
    print(f"Pipeline ready. Open NOC Console at http://127.0.0.1:{args.port}")

    server = ThreadingHTTPServer(("0.0.0.0", args.port), NOCHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server.")
        server.server_close()