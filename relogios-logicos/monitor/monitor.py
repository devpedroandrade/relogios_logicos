"""Monitor / painel de observabilidade.

Papel estritamente passivo: recebe os eventos que os processos reportam, valida as
regras dos relógios (verify.py) e serve o painel web. Também repassa comandos do
painel (evento interno, envio, pausar/retomar modo automático) aos processos pela
rede do Docker. Não participa de nenhum relógio lógico.
"""

import json
import os
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from verify import verify

PORT = int(os.environ.get("PORT", "8080"))
MAX_EVENTS = 5000
STATIC = Path(__file__).parent / "static"


def parse_peers(raw: str) -> dict:
    peers = {}
    for item in raw.split(","):
        item = item.strip()
        if item:
            name, url = item.split("=", 1)
            peers[name.strip()] = url.strip().rstrip("/")
    return peers


PEERS = parse_peers(os.environ["PEERS"])

lock = threading.Lock()
events = {}  # event_id -> evento (deduplica reenvios)


def snapshot(limit=None):
    with lock:
        evs = sorted(events.values(), key=lambda e: (e["ts"], e["index"], e["seq"]))
    return evs[-limit:] if limit else evs


def call_process(name: str, method: str, path: str, payload=None, timeout=3):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(PEERS[name] + path, data, {"Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def live_state() -> list:
    def one(name):
        try:
            return call_process(name, "GET", "/state", timeout=1.5)
        except (urllib.error.URLError, OSError, ValueError):
            return {"process": name, "offline": True}

    with ThreadPoolExecutor(max_workers=len(PEERS)) as pool:
        return list(pool.map(one, PEERS.keys()))


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, code, body: bytes, ctype: str):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, payload):
        self._send(code, json.dumps(payload, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            return self._send(200, (STATIC / "index.html").read_bytes(), "text/html; charset=utf-8")
        if self.path == "/api/config":
            return self._json(200, {"processes": list(PEERS.keys())})
        if self.path.startswith("/api/events"):
            return self._json(200, snapshot(limit=400))
        if self.path == "/api/state":
            return self._json(200, live_state())
        if self.path == "/api/verify":
            return self._json(200, verify(snapshot()))
        if self.path == "/health":
            return self._json(200, {"status": "ok"})
        self._json(404, {"error": "rota inexistente"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        try:
            data = json.loads(self.rfile.read(length)) if length else {}
        except ValueError:
            return self._json(400, {"error": "JSON inválido"})

        if self.path == "/api/events":
            required = ("event_id", "process", "index", "seq", "type", "lamport_before", "lamport_after",
                        "vector_before", "vector_after", "ts")
            if not all(k in data for k in required):
                return self._json(400, {"error": "evento incompleto"})
            with lock:
                events[data["event_id"]] = data
                if len(events) > MAX_EVENTS:
                    oldest = sorted(events.values(), key=lambda e: e["ts"])[: len(events) - MAX_EVENTS]
                    for e in oldest:
                        events.pop(e["event_id"], None)
            return self._json(200, {"stored": True})

        if self.path == "/api/trigger":
            proc = data.get("process")
            if proc not in PEERS:
                return self._json(400, {"error": "processo desconhecido"})
            action = data.get("action")
            try:
                if action == "internal":
                    result = call_process(proc, "POST", "/internal", {"content": data.get("content")})
                elif action == "send":
                    result = call_process(proc, "POST", "/send", {"to": data.get("to", "all"), "content": data.get("content")})
                elif action == "auto":
                    result = call_process(proc, "POST", "/auto", {"enabled": bool(data.get("enabled"))})
                else:
                    return self._json(400, {"error": "ação desconhecida"})
            except urllib.error.HTTPError as exc:
                return self._json(exc.code, {"error": exc.read().decode(errors="replace")})
            except (urllib.error.URLError, OSError) as exc:
                return self._json(502, {"error": f"{proc} indisponível: {exc}"})
            return self._json(200, result)

        self._json(404, {"error": "rota inexistente"})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.daemon_threads = True
    print(f"[monitor] painel em http://localhost:{PORT} processos={list(PEERS)}", flush=True)
    server.serve_forever()
