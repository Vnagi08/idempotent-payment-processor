# Sourced (hidden) at the start of every tape. Runs inside the recording container,
# which is joined to the compose network: services are reached by name.
cd /repo || exit 1
set +m   # no job-control chatter ([1] 42 / Done) for background helpers
export PS1='\[\e[1;36m\]payments\[\e[0m\] \[\e[1;32m\]$\[\e[0m\] '
export DATABASE_URL=postgresql+asyncpg://payments:payments@postgres:5432/payments
export KAFKA_BOOTSTRAP_SERVERS=redpanda:9092
# Unique ids per recording, so every run starts from a fresh order.
RUN=$(date +%H%M%S)
export RUN

# The same scripts as on the host (.\tasks.ps1 simulate, scripts\send_burst.py);
# only the addresses differ.
burst()    { python scripts/send_burst.py --url http://api:8000/webhooks/payments "$@"; }
simulate() { python scripts/simulate_duplicates.py --api http://api:8000 \
                    --prometheus http://prometheus:9090 "$@"; }
sql()      { docker compose exec -T postgres psql -U payments -d payments -c "$1"; }

# One worker JSON log line -> one readable line, for one event id. With "stop" as the
# second argument, jq exits after the event's final outcome line.
_pretty() {
  jq -R -r --unbuffered --arg id "$1" --arg stop "${2:-}" '
    fromjson? | select(.event_id == $id) | . as $rec |
    (.ts[11:19]) + "  " +
    (if .retry_in_s then
        "retry   attempt \(.attempt)/\(.max_attempts), next in \(.retry_in_s * 100 | round / 100)s  " +
        ((.error // "") | split("(")[0]) +
        ((.error // "") | capture("unavailable: (?<why>[A-Za-z]+)") | " (\(.why))") // ""
     elif .outcome then
        "\(.outcome | ascii_upcase)  \(.message)" +
        (if .duplicate_layer then " (\(.duplicate_layer))" else "" end) +
        (if .attempt then "  attempt=\(.attempt)" else "" end)
     else .message end) |
    if ($stop == "stop" and $rec.outcome) then (., halt) else . end'
}

# outcomes <event_id>: how many deliveries ended how (from the worker's outcome lines)
outcomes() {
  docker compose logs --no-log-prefix --since 10m worker 2>/dev/null |
    jq -R -r --arg id "$1" 'fromjson? | select(.event_id == $id and .outcome) |
      .message + (if .duplicate_layer then " (" + .duplicate_layer + ")" else "" end)' |
    sort | uniq -c | sort -rn
}

# follow_worker <event_id> <max seconds>: live worker log for one event, until its outcome.
# Process substitution (not a pipe): bash doesn't wait for `docker logs --follow`, so the
# command returns as soon as jq stops; `timeout` cleans the follower up later.
follow_worker() {
  _pretty "$1" stop < <(timeout "$2" docker compose logs --no-log-prefix --since 30s \
                          --follow worker 2>/dev/null)
}

# postgres_back_in <seconds>: start Postgres again after a delay (in the background)
postgres_back_in() {
  # Double fork: not a job of this shell, so bash prints no "[1] 1234" / "Done".
  ( (sleep "$1"; docker compose start postgres >/dev/null 2>&1
     echo "--- $(date +%H:%M:%S)  postgres started again ---") & )
}
