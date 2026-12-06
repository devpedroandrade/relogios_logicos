#!/usr/bin/env bash
# Cenário manual com causalidade e concorrência (use com AUTO=false ou pause o modo automático).
# Uso: ./scripts/demo.sh   (com `docker compose up` rodando)
set -e
post() {
  local body="${3:-}"; [ -z "$body" ] && body='{}'
  curl -s -X POST "http://localhost:$1$2" -H 'Content-Type: application/json' -d "$body" >/dev/null
}

echo "P1 e P2 fazem eventos internos ao mesmo tempo (concorrentes)"
post 8001 /internal '{"content":"P1 calcula"}' &
post 8002 /internal '{"content":"P2 calcula"}' &
wait
echo "P1 envia a P2 (causalidade P1 -> P2)"
post 8001 /send '{"to":"P2","content":"resultado de P1"}'
sleep 3
echo "P2 faz multicast para P1 e P3"
post 8002 /send '{"to":"all","content":"resposta de P2"}'
sleep 3
echo "P3 fez algo independente: concorrente com o primeiro envio de P1"
post 8003 /internal '{"content":"P3 trabalha sozinho"}'
echo "Pronto. Veja http://localhost:8080 e curl -s localhost:8080/api/verify"
