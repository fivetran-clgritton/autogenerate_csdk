#!/bin/bash
# Trigger a historical resync on each named connection and wait until each one finishes.
# Plain bash 3 (macOS): no associative arrays. The API key comes from FIVETRAN_API_KEY and is never printed.
# Connection ids come from deploy/connections.local.env (git-ignored; copy connections.example.env).
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[ -f "$HERE/connections.local.env" ] && . "$HERE/connections.local.env"
api() { curl -s -m 60 -H "Authorization: Basic $FIVETRAN_API_KEY" -H "Content-Type: application/json" "$@"; }
status() { api "https://api.fivetran.com/v1/connections/$1" | python3 -c "
import sys,json
x=json.load(sys.stdin)['data']; s=x['status']
print(s.get('sync_state'), x.get('succeeded_at'), x.get('failed_at'))"; }
id_of() { case $1 in iris) echo "$ID_IRIS";; exasol) echo "$ID_EXASOL";; h2) echo "$ID_H2";; cubrid) echo "$ID_CUBRID";; mimer) echo "$ID_MIMER";; esac; }
NAMES="${*:-iris exasol h2 cubrid mimer}"
WORK=$(mktemp -d)
for n in $NAMES; do
  id=$(id_of $n)
  status $id | cut -d' ' -f2- > $WORK/before_$n
  r=$(api -X POST "https://api.fivetran.com/v1/connections/$id/resync" -d '{}' | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('code'), str(d.get('message'))[:90])")
  echo "$(date -u +%H:%M:%S) trigger resync $n ($id): $r"
done
for i in $(seq 1 180); do
  sleep 20
  alldone=1
  for n in $NAMES; do
    [ -f $WORK/done_$n ] && continue
    cur=$(status $(id_of $n))
    st=$(echo "$cur" | cut -d' ' -f1); rest=$(echo "$cur" | cut -d' ' -f2-)
    if [ "$st" = "scheduled" ] && [ "$rest" != "$(cat $WORK/before_$n)" ]; then
      touch $WORK/done_$n; echo "$(date -u +%H:%M:%S) $n finished: $cur"
    else alldone=0; fi
  done
  [ $alldone = 1 ] && break
done
rm -rf $WORK
echo RESYNC-WATCH-DONE
