#!/usr/bin/env bash
# Measures the running Compose stack and writes raw output to a directory.
#
#   scripts/bench.sh <output-dir> <scenario>...
#
# Scenarios:
#   submit      1000 tasks as fast as the HTTP API accepts them (adds 1000 queued
#               tasks that take minutes to drain, so run it last or on its own)
#   latency     120 tasks at 2/s, below capacity: due time to execution start
#   throughput  300 tasks at once, no failures
#   crash       300 tasks at once, one worker killed with SIGKILL mid-run
#   failover    10 x SIGKILL a worker, time until the coordinator evicts it
#
# The stack must already be up ("docker compose up -d"). Nothing is deleted:
# each run finds its own tasks by a unique command prefix. All times come from
# the Docker host's clock, so client/server clock skew cannot affect them.
set -euo pipefail
cd "$(dirname "$0")/.."

out=${1:?usage: scripts/bench.sh <output-dir> <scenario>...}; shift
[ $# -gt 0 ] || { echo "name at least one scenario" >&2; exit 2; }
mkdir -p "$out"

sql() { docker compose exec -T postgres sh -c 'psql -qXAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@" </dev/null; }
load() { docker compose --profile bench run --rm -T --no-deps loadgen "$@" </dev/null; }
workers() { docker compose ps -q worker; }
seconds_between() { sql -c "SELECT round(extract(epoch FROM '$2'::timestamptz - '$1'::timestamptz)::numeric, 3)"; }

header() {
  echo "# scenario:  $1"
  echo "# command:   scripts/bench.sh $out $1"
  echo "# date:      $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "# commit:    ${BENCH_COMMIT:-$(git describe --always --dirty --exclude '*' 2>/dev/null || echo unknown)}"
  echo "# host:      $(uname -srm)"
  if [ "$(uname)" = Darwin ]; then
    echo "# cpu:       $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores"
    echo "# memory:    $(($(sysctl -n hw.memsize) / 1048576)) MiB"
  else
    echo "# cpu:       $(awk -F': ' '/model name/{print $2; exit}' /proc/cpuinfo), $(nproc) vCPU"
    echo "# memory:    $(awk '/MemTotal/{print int($2/1024)}' /proc/meminfo) MiB"
  fi
  echo "# docker:    $(docker info -f '{{.ServerVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes available to containers')"
  echo "# load avg:  $(uptime | sed 's/.*load average[s]*: //')"
  echo "# workers:   $(workers | wc -l | tr -d ' ') containers x 5 goroutines, 5 s simulated work per task"
  echo
}

wait_until_done() { # prefix, expected count, timeout seconds
  local deadline=$((SECONDS + $3)) done=0
  while [ "$SECONDS" -lt "$deadline" ]; do
    done=$(sql -c "SELECT count(*) FROM tasks WHERE command LIKE '$1-%' AND (completed_at IS NOT NULL OR failed_at IS NOT NULL)")
    [ "$done" -ge "$2" ] && return 0
    sleep 2
  done
  echo "TIMEOUT: only $done of $2 tasks finished within $3 s"; return 1
}

wait_for_idle_pool() { # all workers registered, nothing pending
  local want; want=$(workers | wc -l | tr -d ' ')
  for _ in $(seq 60); do
    # Only the newest size counts; older lines may predate a kill or restart.
    [ "$(docker compose logs --no-log-prefix --tail 400 coordinator | sed -n 's/.*Worker pool size after eviction check: //p' | tail -1)" = "$want" ] && return 0
    sleep 1
  done
  echo "worker pool did not reach $want" >&2; return 1
}

report() { # prefix
  sql -x -c "
    WITH t AS (SELECT *, extract(epoch FROM started_at - scheduled_at) AS lat
               FROM tasks WHERE command LIKE '$1-%')
    SELECT count(*)                                            AS tasks_submitted,
           count(completed_at)                                 AS tasks_completed,
           count(failed_at)                                    AS tasks_failed,
           count(*) FILTER (WHERE retry_count > 0 AND completed_at IS NOT NULL) AS tasks_recovered_after_crash,
           round(extract(epoch FROM max(completed_at) - min(scheduled_at))::numeric, 3) AS makespan_s,
           round((count(completed_at) / extract(epoch FROM max(completed_at) - min(scheduled_at)))::numeric, 3) AS throughput_tasks_per_s,
           round((percentile_cont(0.50) WITHIN GROUP (ORDER BY lat))::numeric, 3) AS scheduling_latency_p50_s,
           round((percentile_cont(0.95) WITHIN GROUP (ORDER BY lat))::numeric, 3) AS scheduling_latency_p95_s,
           round(max(lat)::numeric, 3)                         AS scheduling_latency_max_s
    FROM t"
}

# Counts from worker logs, including killed containers: the database keeps only
# the latest attempt, so it cannot show that a task ran twice.
executions() { # prefix, name
  local ids="$out/.ids" logs="$out/.logs" id
  sql -c "SELECT id FROM tasks WHERE command LIKE '$1-%'" > "$ids"
  for id in $(docker compose ps -aq worker); do docker logs "$id" 2>&1; done > "$logs"
  local started completed
  started=$(sed -n 's/.*Processing task=\([^ ]*\).*/\1/p' "$logs" | grep -Fxf "$ids" | sort | uniq -c | awk '$1>1' | wc -l | tr -d ' ')
  completed=$(sed -n 's/.*Completed task=\([^ ]*\).*/\1/p' "$logs" | grep -Fxf "$ids" | sort | uniq -c | awk '$1>1' | wc -l | tr -d ' ')
  echo "tasks_started_more_than_once|$started"
  echo "tasks_run_to_completion_more_than_once|$completed"
  rm -f "$ids" "$logs"
}

dump_rows() { # prefix, file
  sql --csv -P tuples_only=off -c "SELECT id, command, scheduled_at, picked_at, started_at, completed_at, failed_at, worker_id, retry_count
           FROM tasks WHERE command LIKE '$1-%' ORDER BY scheduled_at" > "$2"
}

kill_worker() { # container id -> prints kill time
  docker kill "$1" >/dev/null
  docker inspect -f '{{.State.FinishedAt}}' "$1"
}

eviction_time() { # kill time -> prints time of the first eviction after it
  for _ in $(seq 150); do
    local line; line=$(docker logs -t --since "$1" "$(docker compose ps -q coordinator)" 2>&1 | grep -m1 'Removing inactive worker' || true)
    [ -n "$line" ] && { echo "${line%% *}"; return 0; }
    sleep 0.2
  done
  return 1
}

run_submit() {
  load -n 1000 -concurrency 20 -prefix "$prefix"
}

run_latency() {
  load -n 120 -rate 2 -prefix "$prefix"
  wait_until_done "$prefix" 120 120
  report "$prefix"; executions "$prefix"; dump_rows "$prefix" "$out/latency-tasks.csv"
}

run_throughput() {
  load -n 300 -concurrency 20 -prefix "$prefix"
  wait_until_done "$prefix" 300 300
  report "$prefix"; executions "$prefix"; dump_rows "$prefix" "$out/throughput-tasks.csv"
}

run_crash() {
  local victim killed evicted
  victim=$(workers | head -1)
  local begin; begin=$(sql -c "SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
  load -n 300 -concurrency 20 -prefix "$prefix"
  # Kill only once the victim is running tasks from this run. The pool was idle
  # at $begin, so older log lines from an earlier scenario must not count.
  until [ "$(docker logs --since "$begin" "$victim" 2>&1 | grep -c 'Processing task=')" -ge 5 ]; do sleep 0.2; done
  sleep 2
  killed=$(kill_worker "$victim")
  evicted=$(eviction_time "$killed")
  echo "worker_killed_at|$killed"
  echo "worker_evicted_at|$evicted"
  echo "eviction_s|$(seconds_between "$killed" "$evicted")"
  wait_until_done "$prefix" 300 900
  report "$prefix"; executions "$prefix"; dump_rows "$prefix" "$out/crash-tasks.csv"
  docker start "$victim" >/dev/null
  if [ "$(sql -c "SELECT count(*) FROM tasks WHERE command LIKE '$prefix-%' AND retry_count > 0")" -eq 0 ]; then
    echo "INVALID: the killed worker held no tasks, so nothing was recovered"; return 1
  fi
}

run_failover() {
  local trials=10 i victim killed evicted s all=""
  for i in $(seq "$trials"); do
    victim=$(workers | head -1)
    sleep "$((RANDOM % 5)).$((RANDOM % 10))" # vary the kill's phase within the 5 s heartbeat
    killed=$(kill_worker "$victim")
    evicted=$(eviction_time "$killed")
    s=$(seconds_between "$killed" "$evicted")
    echo "trial $i: killed=$killed evicted=$evicted failover_s=$s"
    all="$all($s),"
    docker start "$victim" >/dev/null
    wait_for_idle_pool
  done
  sql -x -c "SELECT count(*) AS trials, min(s) AS failover_min_s,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY s) AS failover_median_s,
      max(s) AS failover_max_s FROM (VALUES ${all%,}) v(s)"
}

for scenario in "$@"; do
  prefix="bench-$scenario-$(date +%s)-$$"
  {
    wait_for_idle_pool
    header "$scenario"
    "run_$scenario"
  } 2>&1 | tee "$out/$scenario.txt"
done
