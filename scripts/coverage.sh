#!/usr/bin/env bash
# Run every pipeline document in the e2e work directory through the Go engine's
# `validate` and, where it validates, `run`. The point is an honest coverage
# matrix: what the second engine can do against the real pipelines today, and
# exactly which typed error stops it where it cannot.
#
#   W=path/to/xogtatech-e2e/live/work scripts/coverage.sh
ETLGO=${ETLGO:-./artio-etl}
W=${W:?set W to the e2e stack\'s live/work directory}
OUT=${OUT:-$(mktemp -d)/covwarehouse}
rm -rf "$OUT"

printf '%-34s %-10s %-10s %s\n' PIPELINE VALIDATE RUN DETAIL
printf '%-34s %-10s %-10s %s\n' "---------------------------------" "--------" "--------" "------"

ok=0; ran=0; vfail=0; rfail=0
for f in "$W"/*.pipeline.json; do
  name=$(basename "$f" .pipeline.json)

  if ! verr=$("$ETLGO" validate --file "$f" 2>&1 >/dev/null); then
    printf '%-34s %-10s %-10s %s\n' "$name" "no" "-" "$(printf '%s' "$verr" | head -1 | cut -c1-64)"
    vfail=$((vfail+1)); continue
  fi
  ok=$((ok+1))

  if rjson=$("$ETLGO" run --file "$f" --connections-file "$W/connections.json" \
             --catalogs-file "$W/catalogs.json" --param load_mode=full --param min_balance=0 \
             --warehouse "$OUT" --format parquet 2>&1); then
    rows=$(printf '%s' "$rjson" | python3 -c "
import json,sys
try:
    d=json.load(sys.stdin)
    t=d.get('targets') or [{}]
    print('%d rows' % sum(x.get('rowCount',0) for x in t))
except Exception: print('?')
" 2>/dev/null)
    printf '%-34s %-10s %-10s %s\n' "$name" "yes" "yes" "$rows"
    ran=$((ran+1))
  else
    detail=$(printf '%s' "$rjson" | python3 -c "
import json,sys
raw=sys.stdin.read()
try:
    d=json.loads(raw); e=d.get('error') or {}
    print((e.get('code','?')+': '+e.get('message',''))[:64])
except Exception:
    print(raw.strip().splitlines()[0][:64] if raw.strip() else 'unknown')
" 2>/dev/null)
    printf '%-34s %-10s %-10s %s\n' "$name" "yes" "no" "$detail"
    rfail=$((rfail+1))
  fi
done

echo
echo "validated=$ok  ran=$ran  validate_failed=$vfail  run_failed=$rfail"
