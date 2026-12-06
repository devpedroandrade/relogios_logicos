"""Processo Pi do sistema distribuído (um microsserviço = um contêiner).

Cada processo:
  * mantém em memória um relógio de Lamport e um relógio vetorial;
  * gera eventos INTERNO, ENVIO e RECEBIMENTO (automaticamente e/ou via API);
  * envia mensagens aos pares por HTTP, com atraso aleatório de rede;
  * registra cada evento no terminal e o reporta ao monitor (somente leitura).

O monitor é apenas observador: nenhum relógio depende dele.

Configuração por variáveis de ambiente (ver README).
"""

import json
import os
import queue
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from clocks import LamportClock, VectorClock

# ----------------------------------------------------------------------------
# Configuração
# ----------------------------------------------------------------------------


def env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def parse_peers(raw: str) -> dict:
    """'P1=http://p1:8000,P2=http://p2:8000' -> {'P1': 'http://p1:8000', ...} (ordem preservada)."""
    peers = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, url = item.split("=", 1)
        peers[name.strip()] = url.strip().rstrip("/")
    return peers


NAME = os.environ["PROCESS_ID"]
PEERS = parse_peers(os.environ["PEERS"])
PORT = int(os.environ.get("PORT", "8000"))
MONITOR_URL = os.environ.get("MONITOR_URL", "").rstrip("/")
LOG_FORMAT = os.environ.get("LOG_FORMAT", "pretty")  # pretty | json

AUTO_DEFAULT = os.environ.get("AUTO", "true").lower() == "true"
STARTUP_DELAY = env_float("STARTUP_DELAY", 4.0)
AUTO_INTERVAL = (env_float("AUTO_INTERVAL_MIN", 0.8), env_float("AUTO_INTERVAL_MAX", 3.0))
NET_DELAY = (env_float("NET_DELAY_MIN", 0.05), env_float("NET_DELAY_MAX", 2.5))
PROC_DELAY = (env_float("PROC_DELAY_MIN", 0.0), env_float("PROC_DELAY_MAX", 0.6))
P_INTERNAL = env_float("P_INTERNAL", 0.40)
P_SEND = env_float("P_SEND", 0.45)  # o restante vira multicast
DELIVERY_RETRIES = int(os.environ.get("DELIVERY_RETRIES", "8"))

if "SEED" in os.environ:
    random.seed(f"{os.environ['SEED']}-{NAME}")

INTERNAL_TASKS = ["validar pedido", "calcular frete", "gravar log local", "atualizar cache", "verificar estoque"]
MESSAGE_TOPICS = ["pedido criado", "pagamento aprovado", "estoque atualizado", "nota fiscal emitida", "entrega agendada"]

TYPE_LABEL = {"INTERNO": "INTERNO    ", "ENVIO": "ENVIO      ", "RECEBIMENTO": "RECEBIMENTO"}


# ----------------------------------------------------------------------------
# Nó
# ----------------------------------------------------------------------------


class Node:
    def __init__(self) -> None:
        self.names = list(PEERS.keys())
        if NAME not in self.names:
            sys.exit(f"PROCESS_ID={NAME} não consta em PEERS={self.names}")
        self.index = self.names.index(NAME)
        self.n = len(self.names)

        self.lamport = LamportClock()
        self.vector = VectorClock(self.n, self.index)

        self.lock = threading.Lock()  # protege relógios + seq + msg_counter + emissão do log
        self.seq = 0
        self.msg_counter = 0
        self.history = deque(maxlen=500)
        self.auto_enabled = threading.Event()
        if AUTO_DEFAULT:
            self.auto_enabled.set()

        self.report_queue: "queue.Queue[dict]" = queue.Queue()

    # --- eventos -------------------------------------------------------------

    def internal_event(self, content: str) -> dict:
        with self.lock:
            lb, vb = self.lamport.value, self.vector.snapshot()
            self.lamport.tick()
            self.vector.tick()
            return self._emit("INTERNO", None, content, [], lb, vb, None, None)

    def send_event(self, dests: list, content: str) -> dict:
        """Evento de envio (unicast se len(dests)==1, multicast caso contrário).

        O relógio é incrementado UMA vez e o mesmo carimbo viaja para todos os destinos.
        O atraso de rede acontece depois do evento, em threads separadas, o que permite
        que mensagens cheguem fora de ordem e evidencia concorrência.
        """
        with self.lock:
            lb, vb = self.lamport.value, self.vector.snapshot()
            self.msg_counter += 1
            msg_id = f"{NAME}-m{self.msg_counter}"
            self.lamport.tick()
            self.vector.tick()
            message = {
                "msg_id": msg_id,
                "sender": NAME,
                "content": content,
                "lamport": self.lamport.value,
                "vector": self.vector.snapshot(),
            }
            event = self._emit("ENVIO", msg_id, content, dests, lb, vb, message["lamport"], message["vector"])
        for dest in dests:
            threading.Thread(target=self._deliver, args=(dest, message), daemon=True).start()
        return event

    def receive_event(self, message: dict) -> dict:
        lm, vm = message["lamport"], message["vector"]
        # atraso de processamento: a mensagem fica "na fila" antes de ser consumida
        time.sleep(random.uniform(*PROC_DELAY))
        with self.lock:
            lb, vb = self.lamport.value, self.vector.snapshot()
            self.lamport.receive(lm)
            self.vector.receive(vm)
            return self._emit(
                "RECEBIMENTO", message["msg_id"], message.get("content", ""), [message["sender"]], lb, vb, lm, list(vm)
            )

    # --- infraestrutura ------------------------------------------------------

    def _emit(self, etype, msg_id, content, peers, lb, vb, msg_l, msg_v) -> dict:
        """Chamar com self.lock adquirido: registra o evento com estado antes/depois."""
        self.seq += 1
        event = {
            "ts": time.time(),
            "process": NAME,
            "index": self.index,
            "seq": self.seq,
            "event_id": f"{NAME}#{self.seq}",
            "type": etype,
            "msg_id": msg_id,
            "content": content,
            "peers": peers,
            "lamport_before": lb,
            "lamport_after": self.lamport.value,
            "vector_before": vb,
            "vector_after": self.vector.snapshot(),
            "msg_lamport": msg_l,
            "msg_vector": msg_v,
        }
        self.history.append(event)
        self._print(event)
        if MONITOR_URL:
            self.report_queue.put(event)
        return event

    @staticmethod
    def _print(e: dict) -> None:
        if LOG_FORMAT == "json":
            print(json.dumps(e, ensure_ascii=False), flush=True)
            return
        hhmmss = time.strftime("%H:%M:%S", time.localtime(e["ts"])) + f".{int(e['ts'] * 1000) % 1000:03d}"
        if e["type"] == "ENVIO":
            link = "-> " + ",".join(e["peers"])
        elif e["type"] == "RECEBIMENTO":
            link = "<- " + ",".join(e["peers"])
        else:
            link = ""
        ref = e["msg_id"] or "-"
        print(
            f"{hhmmss} {e['process']} #{e['seq']:<3} {TYPE_LABEL[e['type']]} msg={ref:<8} {link:<9} "
            f"L {e['lamport_before']}->{e['lamport_after']}  "
            f"V {e['vector_before']}->{e['vector_after']}  \"{e['content']}\"",
            flush=True,
        )

    def _deliver(self, dest: str, message: dict) -> None:
        time.sleep(random.uniform(*NET_DELAY))  # atraso de rede simulado
        url = PEERS[dest] + "/message"
        body = json.dumps(message).encode()
        for attempt in range(1, DELIVERY_RETRIES + 1):
            try:
                req = urllib.request.Request(url, body, {"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=15):
                    return
            except (urllib.error.URLError, OSError) as exc:
                print(f"[{NAME}] falha ao entregar {message['msg_id']} a {dest} (tentativa {attempt}): {exc}", flush=True)
                time.sleep(1.0)
        print(f"[{NAME}] mensagem {message['msg_id']} para {dest} descartada após {DELIVERY_RETRIES} tentativas", flush=True)

    def report_worker(self) -> None:
        """Envia eventos ao monitor em ordem; repete o mesmo evento até conseguir."""
        while True:
            event = self.report_queue.get()
            while True:
                try:
                    req = urllib.request.Request(
                        MONITOR_URL + "/api/events", json.dumps(event).encode(), {"Content-Type": "application/json"}
                    )
                    with urllib.request.urlopen(req, timeout=5):
                        break
                except (urllib.error.URLError, OSError):
                    time.sleep(1.0)

    def auto_loop(self) -> None:
        others = [p for p in self.names if p != NAME]
        time.sleep(STARTUP_DELAY)  # dá tempo para os demais contêineres subirem
        while True:
            time.sleep(random.uniform(*AUTO_INTERVAL))
            if not self.auto_enabled.is_set():
                continue
            r = random.random()
            if r < P_INTERNAL:
                self.internal_event(random.choice(INTERNAL_TASKS))
            elif r < P_INTERNAL + P_SEND or len(others) < 2:
                self.send_event([random.choice(others)], random.choice(MESSAGE_TOPICS))
            else:
                self.send_event(list(others), random.choice(MESSAGE_TOPICS))  # multicast

    def state(self) -> dict:
        with self.lock:
            return {
                "process": NAME,
                "index": self.index,
                "peers": self.names,
                "lamport": self.lamport.value,
                "vector": self.vector.snapshot(),
                "events": self.seq,
                "auto": self.auto_enabled.is_set(),
            }


node = Node()


# ----------------------------------------------------------------------------
# API HTTP
# ----------------------------------------------------------------------------


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # silencia o log padrão de acesso
        pass

    def _json(self, code: int, payload) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        return json.loads(self.rfile.read(length))

    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"status": "ok", "process": NAME})
        elif self.path == "/state":
            self._json(200, node.state())
        elif self.path == "/events":
            with node.lock:
                self._json(200, list(node.history))
        else:
            self._json(404, {"error": "rota inexistente"})

    def do_POST(self):
        try:
            data = self._body()
        except (ValueError, json.JSONDecodeError):
            return self._json(400, {"error": "JSON inválido"})

        if self.path == "/message":  # recebimento vindo de outro processo
            if not all(k in data for k in ("msg_id", "sender", "lamport", "vector")):
                return self._json(400, {"error": "mensagem incompleta"})
            if len(data["vector"]) != node.n or data["sender"] not in PEERS:
                return self._json(400, {"error": "vetor ou remetente inválido"})
            event = node.receive_event(data)
            return self._json(200, event)

        if self.path == "/internal":
            return self._json(200, node.internal_event(data.get("content") or random.choice(INTERNAL_TASKS)))

        if self.path == "/send":
            to = data.get("to", "all")
            if to == "all":
                dests = [p for p in node.names if p != NAME]
            elif isinstance(to, str):
                dests = [to]
            else:
                dests = list(dict.fromkeys(to))
            invalid = [d for d in dests if d not in PEERS or d == NAME]
            if not dests or invalid:
                return self._json(400, {"error": f"destinos inválidos: {invalid or 'nenhum destino'}"})
            return self._json(200, node.send_event(dests, data.get("content") or random.choice(MESSAGE_TOPICS)))

        if self.path == "/auto":
            if data.get("enabled", True):
                node.auto_enabled.set()
            else:
                node.auto_enabled.clear()
            return self._json(200, node.state())

        self._json(404, {"error": "rota inexistente"})


def main() -> None:
    threading.Thread(target=node.auto_loop, daemon=True).start()
    if MONITOR_URL:
        threading.Thread(target=node.report_worker, daemon=True).start()
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.daemon_threads = True
    print(f"[{NAME}] índice={node.index} n={node.n} porta={PORT} auto={node.auto_enabled.is_set()}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
