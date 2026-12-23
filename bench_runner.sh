#!/usr/bin/env bash
# Job-queue benchmark: runs loadgen at several worker counts, several times each, in shuffled order.
# Run from the repo root after: source script/env.sh
# DESTRUCTIVE: truncates the jobs table in $DB before every run. Use a dedicated test database.
set -euo pipefail

# ---------- settings (override with env vars) ----------
DB="${DB:-jobs_test}"
CTR="${CTR:-job-testdb}"
PSQL="${PSQL:-podman exec -i $CTR psql -U tester -d $DB}"
CONFIGS="${CONFIGS:-1:3 4:6 8:10 16:18 32:34 64:66}" # workers:max_conns
# CONFIGS="${CONFIGS:-32:34 64:66}"
REPEATS="${REPEATS:-3}"
JOBS="${JOBS:-10000}"
SEED_COMPLETED="${SEED_COMPLETED:-0}"
TIMEOUT="${TIMEOUT:-900s}"
OUT="${OUT:-bench-results/$(date +%Y%m%d-%H%M%S)}"

sql() { $PSQL -Atq -c "$1" </dev/null; } # </dev/null: "podman exec -i" would otherwise eat the loop's stdin

stop_samplers() {
  kill ${VM:-} ${WS:-} ${LG:-} 2>/dev/null || true
  wait ${VM:-} ${WS:-} ${LG:-} 2>/dev/null || true
  sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'bench_sampler'" >/dev/null 2>&1 || true
  VM="" WS="" LG=""
}
trap stop_samplers EXIT

# ---------- guards: only what protects the TRUNCATE and the evidence ----------
[[ "$(sql 'SELECT current_database()')" == "$DB" ]] || {
  echo "PSQL does not reach database $DB"; exit 1
}
: "${DATABASE_URL:?run: source script/env.sh}"

[[ ! -e "$OUT" ]] || {
  echo "$OUT already exists; results are never overwritten"; exit 1
}
mkdir -p "$OUT/raw" "$OUT/_probe" # _probe: Go ignores "_" directories, so ./... never builds it

# Verify DATABASE_URL reaches the same database, user, and PostgreSQL instance as PSQL.
cat >"$OUT/_probe/db_identity.go" <<'GO'
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer conn.Close(ctx)

	var db, user string
	var started int64
	err = conn.QueryRow(ctx, `
		SELECT current_database(),
		       current_user,
		       extract(epoch FROM pg_postmaster_start_time())::bigint
	`).Scan(&db, &user, &started)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("%s|%s|%d\n", db, user, started)
}
GO

psql_identity=$(sql "
  SELECT current_database() || '|' ||
         current_user || '|' ||
         extract(epoch FROM pg_postmaster_start_time())::bigint
") || {
  echo "Could not identify PSQL database instance"; exit 1
}

loadgen_identity=$(DATABASE_URL="$DATABASE_URL" go run "$OUT/_probe/db_identity.go") || {
  echo "Could not connect to database through DATABASE_URL"
  exit 1
}

[[ "$psql_identity" == "$loadgen_identity" ]] || {
  echo "Database mismatch:"
  echo "  PSQL:       $psql_identity"
  echo "  DATABASE_URL: $loadgen_identity"
  exit 1
}

# ---------- environment record ----------
{
  echo "== run =="
  date -Is
  echo "configs=$CONFIGS repeats=$REPEATS jobs=$JOBS seed_completed=$SEED_COMPLETED db=$DB"
  echo "database_url=$(sed -E 's#//[^@/]*@#//***@#' <<<"$DATABASE_URL")"
  echo "database_identity=$psql_identity"
  echo "== git =="
  git rev-parse HEAD || true
  git status --short || true
  echo "== go =="
  go version
  echo "== host =="
  uname -a
  echo "nproc=$(nproc)"
  free -m
  lscpu | grep -E 'Model name|Thread|Core|Socket' || true
  echo "== container =="
  podman --version
  podman inspect "$CTR" --format '{{json .Mounts}}' || true
  echo "== postgres =="
  sql "SELECT version()"
  for s in synchronous_commit fsync wal_sync_method full_page_writes shared_buffers \
    max_connections max_wal_size checkpoint_timeout autovacuum; do
    echo "$s = $(sql "SHOW $s")"
  done
} >"$OUT/env.txt" 2>&1
echo "Reminder: laptop plugged in, battery saver off, heavy apps closed." | tee -a "$OUT/env.txt"

BIN="${LOADGEN_BIN:-$OUT/loadgen}"
[[ -n "${LOADGEN_BIN:-}" ]] || go build -o "$BIN" ./cmd/loadgen

# ---------- one measured run: sets THROUGHPUT and CPU, returns 1 if not all jobs completed ----------
run_one() {
  local raw="$OUT/raw/$1" line loadgen_rc=0
  THROUGHPUT="" CPU="NA"

  # explicit "|| return 1": errexit is off inside a function called from || or if
  sql "TRUNCATE jobs" >/dev/null || {
    echo "FAILED at line $LINENO of the script" >&2; return 1
  }

  if ((SEED_COMPLETED > 0)); then
    sql "INSERT INTO jobs (id, payload, status, created_at, updated_at)
         SELECT 'seed_done_' || g, '{\"seed\":true}', 'COMPLETED',
                NOW() - INTERVAL '1 hour', NOW()
         FROM generate_series(1, ${SEED_COMPLETED}) AS g;" >/dev/null || {
      echo "FAILED at line $LINENO of the script" >&2; return 1
    }
    sql "ANALYZE jobs" >/dev/null || {
      echo "FAILED at line $LINENO of the script" >&2; return 1
    }
  fi

  vmstat 1 >"$raw.cpu" 2>&1 &
  VM=$!
  printf "SET application_name = 'bench_sampler';\nSELECT COALESCE(wait_event_type || ':' || wait_event, 'on-CPU/none') || '|' || count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid() AND application_name <> 'bench_sampler' GROUP BY wait_event_type, wait_event;\n\\\\watch 1\n" | $PSQL -At >"$raw.waits" 2>&1 &
  WS=$!
  sleep 1 # let the sampler connect

  "$BIN" -jobs "$JOBS" -workers "$2" -max-conns "$3" -timeout "$TIMEOUT" >"$raw.txt" 2>&1 </dev/null &
  LG=$!

  wait "$LG" || loadgen_rc=$?
  LG=""
  stop_samplers

  ((loadgen_rc == 0)) || {
    echo "FAILED: loadgen exited with status $loadgen_rc; see $raw.txt" >&2
    return 1
  }

  CPU=$(awk 'NR>3 && NF>=17 {s += $13 + $14; n++} END {if (n) printf "%.1f", s/n; else print "NA"}' "$raw.cpu")
  line=$(grep 'Result:' "$raw.txt" | tail -1 || true)
  grep -qE "completed=${JOBS},.*out of total=${JOBS}([[:space:]]|$)" <<<"$line" || {
    echo "FAILED at line $LINENO of the script" >&2; return 1
  }

  THROUGHPUT=$(sed -nE 's/.*\(([0-9.]+) jobs\/s\).*/\1/p' <<<"$line")
  [[ "$THROUGHPUT" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
    echo "FAILED: could not parse throughput from: $line" >&2
    return 1
  }
}

# ---------- warm-up (discarded), then shuffled plan ----------
first="${CONFIGS%% *}"
echo "Warm-up (discarded): workers=${first%%:*}"
run_one warmup "${first%%:*}" "${first##*:}" || {
  echo "Warm-up failed; see $OUT/raw/warmup.txt"; exit 1
}

for cfg in $CONFIGS; do for rep in $(seq "$REPEATS"); do echo "$cfg $rep"; done; done | shuf >"$OUT/plan.txt"

printf 'workers\tmax_conns\trep\tjobs_per_s\tcpu_busy_pct\n' >"$OUT/results.tsv"
total=$(wc -l <"$OUT/plan.txt")
n=0
while read -r cfg rep <&3; do
  w=${cfg%%:*}
  c=${cfg##*:}
  n=$((n + 1))
  label="w${w}_c${c}_r${rep}"
  echo "[$n/$total] workers=$w max_conns=$c rep=$rep"
  run_one "$label" "$w" "$c" || {
    THROUGHPUT=FAILED
    echo "  FAILED; see $OUT/raw/$label.txt" >&2
  }
  echo "  -> $THROUGHPUT jobs/s, cpu ${CPU}%"
  printf '%s\t%s\t%s\t%s\t%s\n' "$w" "$c" "$rep" "$THROUGHPUT" "$CPU" >>"$OUT/results.tsv"
done 3<"$OUT/plan.txt"

# ---------- summary ----------
{
  echo "Benchmark summary ($(date -Is)) | jobs per run: $JOBS | repeats: $REPEATS | seeded completed rows: $SEED_COMPLETED | shuffled | warm-up discarded"
  echo
  printf '%-8s %-9s %-6s %-9s %-9s %-9s %-8s %-8s\n' workers max_conns ok median min max spread% cpu%
  awk -F'\t' 'NR>1 {
      k=$1 SUBSEP $2; seen[k]=1; req[k]++
      if ($4 != "FAILED") { n[k]++; v[k,n[k]]=$4; if ($5 != "NA") { cpu[k]+=$5; cn[k]++ } }
    }
    END {
      for (k in seen) {
        m=n[k]+0
        for (i=1;i<=m;i++) a[i]=v[k,i]+0
        for (i=1;i<=m;i++) for (j=i+1;j<=m;j++) if (a[j]<a[i]) { t=a[i]; a[i]=a[j]; a[j]=t }
        if (m) { mn=a[1]; mx=a[m]; med=(m%2 ? a[(m+1)/2] : (a[m/2]+a[m/2+1])/2) } else { mn=mx=med=0 }
        split(k,p,SUBSEP)
        printf "%-8s %-9s %-6s %-9.1f %-9.1f %-9.1f %-8.0f %-8s\n", p[1], p[2], m "/" req[k], med, mn, mx, (med ? (mx-mn)/med*100 : 0), (cn[k] ? sprintf("%.1f", cpu[k]/cn[k]) : "NA")
      }
    }' "$OUT/results.tsv" | sort -k1,1n
  echo
  echo "Wait events (share of sampled active-backend observations, not of elapsed time):"
  for f in "$OUT"/raw/w*_r*.waits; do
    awk -F'|' -v l="$(basename "$f" .waits)" '/^[^|]+\|[0-9]+$/ {e[$1]+=$2; t+=$2}
      END {if (t) {printf "  %-14s", l; for (x in e) printf " %s=%.0f%%", x, e[x]*100/t; print ""}}' "$f"
  done | sort -V
  echo
  echo "Notes: CPU = whole-VM user+system %. Wait events are evidence, not proof of a bottleneck. FAILED runs are excluded from median/min/max."
} | tee "$OUT/summary.txt"
echo "Everything is in $OUT"
