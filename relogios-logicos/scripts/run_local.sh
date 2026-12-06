#!/usr/bin/env bash
# Executa o sistema SEM Docker (só Python 3.9+), útil para depurar.
# Painel: http://localhost:8080   |   Ctrl+C encerra tudo.
set -e
cd "$(dirname "$0")/.."
PEERS="P1=http://127.0.0.1:8001,P2=http://127.0.0.1:8002,P3=http://127.0.0.1:8003"
export PEERS MONITOR_URL=http://127.0.0.1:8080
trap 'kill 0' EXIT
PORT=8080 python3 monitor/monitor.py &
for i in 1 2 3; do
  (cd process && PROCESS_ID=P$i PORT=800$i python3 -u node.py) &
done
wait
