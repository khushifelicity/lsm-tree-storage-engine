"""Run the web demo on your own computer (no Vercel needed).

    python3 serve_web_demo.py          # then open http://localhost:8000

It serves the page in ``public/`` and answers ``/api/engine`` with the same
code that runs on Vercel (``api/engine.py``). Standard library only.
"""
from __future__ import annotations

import json
import os
import sys
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "api"))

import engine  # noqa: E402  (api/engine.py)


class DemoHandler(SimpleHTTPRequestHandler):
    def do_POST(self) -> None:
        if self.path.split("?")[0] != "/api/engine":
            self.send_error(404)
            return
        engine.handler.do_POST(self)  # reuse the Vercel handler logic

    _send = engine.handler._send


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    handler = partial(DemoHandler, directory=os.path.join(HERE, "public"))
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    print(f"Web demo running at http://localhost:{port}  (press Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
