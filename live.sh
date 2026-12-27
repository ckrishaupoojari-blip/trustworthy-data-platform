#!/bin/bash
# Starts/stops the live order stream: generator -> database -> producer -> Redpanda -> ingest -> Bronze.
# Usage: ./live.sh start [orders_per_sec] [null_rate]   |   ./live.sh stop   |   ./live.sh status
ROOT="${ROOT:-$HOME/trustplatform}"
cd "$ROOT" || exit 1
[ -f .venv/bin/activate ] && source .venv/bin/activate
mkdir -p logs_live
PROCS="ingest producer generator"

cmd_for() {
  case "$1" in
    generator) echo "python -u src/live_generator.py --rate $RATE --null-rate $NULLRATE" ;;
    producer)  echo "python -u src/producer.py" ;;
    ingest)    echo "python -W ignore -u src/ingest.py" ;;
  esac
}

running() { [ -f "logs_live/$1.pid" ] && kill -0 "$(cat "logs_live/$1.pid")" 2>/dev/null; }

start() {
  RATE="${1:-20}"; NULLRATE="${2:-0}"
  for p in $PROCS; do
    if running "$p"; then echo "$p already running"; continue; fi
    nohup $(cmd_for "$p") > "logs_live/$p.log" 2>&1 &
    echo $! > "logs_live/$p.pid"
    echo "started $p (pid $!)"
  done
}

stop() {
  for p in $PROCS; do
    if running "$p"; then kill "$(cat "logs_live/$p.pid")" && echo "stopped $p"; fi
    rm -f "logs_live/$p.pid"
  done
}

status() {
  for p in $PROCS; do
    if running "$p"; then echo "$p: running  | $(tail -n 1 "logs_live/$p.log" 2>/dev/null)"; else echo "$p: stopped"; fi
  done
}

case "$1" in
  start) start "$2" "$3" ;;
  stop) stop ;;
  status) status ;;
  *) echo "usage: ./live.sh start [orders_per_sec] [null_rate] | stop | status" ;;
esac
