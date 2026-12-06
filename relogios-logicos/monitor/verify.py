"""Validação independente dos eventos reportados pelos processos.

O monitor não confia nos processos: ele reaplica as regras formais de Lamport e
do relógio vetorial a cada evento e confere propriedades globais.

Verificações
  1. regra: o estado "depois" de cada evento é exatamente o que a regra produz a
     partir do estado "antes" (e, no recebimento, do carimbo da mensagem);
  2. continuidade: o "antes" de um evento é o "depois" do evento anterior do
     mesmo processo;
  3. mensagens: o carimbo que chegou é igual ao carimbo que saiu, e o envio
     precede causalmente o recebimento (vetor);
  4. condição de relógio de Lamport: se a → b (vetorial), então L(a) < L(b);
  5. concorrência: pares a ∥ b (vetorial) e quantos deles o Lamport ordena
     mesmo sem haver causalidade (o Lamport não distingue esses casos).
"""

from typing import Dict, List

MAX_PAIRS_WINDOW = 500  # limita o custo O(n²) da checagem global


def compare_vectors(a, b) -> str:
    le = all(x <= y for x, y in zip(a, b))
    ge = all(x >= y for x, y in zip(a, b))
    if le and ge:
        return "equal"
    if le:
        return "before"
    if ge:
        return "after"
    return "concurrent"


def expected_after(e: dict):
    """Estado esperado (Lamport, vetor) após o evento, segundo as regras."""
    lb, vb, i = e["lamport_before"], list(e["vector_before"]), e["index"]
    if e["type"] in ("INTERNO", "ENVIO"):
        va = list(vb)
        va[i] += 1
        return lb + 1, va
    lm, vm = e["msg_lamport"], e["msg_vector"]
    va = [max(a, b) for a, b in zip(vb, vm)]
    va[i] += 1
    return max(lb, lm) + 1, va


def verify(events: List[dict]) -> dict:
    violations: List[str] = []
    by_process: Dict[str, List[dict]] = {}
    for e in events:
        by_process.setdefault(e["process"], []).append(e)

    # 1) regras e 2) continuidade
    rule_ok = 0
    for proc, evs in by_process.items():
        evs.sort(key=lambda x: x["seq"])
        prev = None
        for e in evs:
            exp_l, exp_v = expected_after(e)
            if e["lamport_after"] == exp_l and list(e["vector_after"]) == exp_v:
                rule_ok += 1
            else:
                violations.append(
                    f"{e['event_id']}: regra violada (esperado L={exp_l} V={exp_v}, "
                    f"obtido L={e['lamport_after']} V={e['vector_after']})"
                )
            if prev is not None and prev["seq"] + 1 == e["seq"]:
                if prev["lamport_after"] != e["lamport_before"] or prev["vector_after"] != e["vector_before"]:
                    violations.append(f"{e['event_id']}: estado 'antes' difere do 'depois' de {prev['event_id']}")
            prev = e

    # 3) mensagens
    sends = {e["msg_id"]: e for e in events if e["type"] == "ENVIO"}
    msgs_checked = 0
    for r in (e for e in events if e["type"] == "RECEBIMENTO"):
        s = sends.get(r["msg_id"])
        if s is None:
            continue  # envio ainda não reportado (ordem de chegada ao monitor)
        msgs_checked += 1
        if r["msg_lamport"] != s["lamport_after"] or list(r["msg_vector"]) != list(s["vector_after"]):
            violations.append(f"{r['msg_id']}: carimbo recebido difere do carimbo enviado")
        if compare_vectors(s["vector_after"], r["vector_after"]) != "before":
            violations.append(f"{r['msg_id']}: envio não precede o recebimento no relógio vetorial")

    # 4) e 5) pares de eventos
    window = sorted(events, key=lambda x: x["ts"])[-MAX_PAIRS_WINDOW:]
    pairs = causal = concurrent = spurious = 0
    for x in range(len(window)):
        a = window[x]
        for y in range(x + 1, len(window)):
            b = window[y]
            rel = compare_vectors(a["vector_after"], b["vector_after"])
            pairs += 1
            if rel in ("before", "after"):
                causal += 1
                first, second = (a, b) if rel == "before" else (b, a)
                if not first["lamport_after"] < second["lamport_after"]:
                    violations.append(
                        f"condição de Lamport violada: {first['event_id']} → {second['event_id']} "
                        f"mas L={first['lamport_after']} ≥ {second['lamport_after']}"
                    )
            elif rel == "concurrent":
                concurrent += 1
                if a["lamport_after"] != b["lamport_after"]:
                    spurious += 1

    return {
        "ok": not violations,
        "events": len(events),
        "rule_ok": rule_ok,
        "messages_checked": msgs_checked,
        "pairs": pairs,
        "causal_pairs": causal,
        "concurrent_pairs": concurrent,
        "lamport_orders_concurrent": spurious,
        "violations": violations[:50],
        "violation_count": len(violations),
    }
