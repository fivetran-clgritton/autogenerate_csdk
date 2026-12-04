set -u
# Fresh `fivetran debug` sync of each named connector (repo folder <db>/) into $WORK/tc/<db>, then
# inspect the local DuckDB warehouse with show_column_types.py / big_values.py.
# Env: CSDK_CONNECTOR_ROOT (repo), CSDK_WORK_DIR (default ~/csdk-debug), CSDK_CONFIG_DIR, CSDK_VENV.
HOME_=${HOME}
ROOT=${CSDK_CONNECTOR_ROOT:-$(cd "$(dirname "$0")/../.." && pwd)}
WORK=${CSDK_WORK_DIR:-$HOME_/csdk-debug}
CONFIGS=${CSDK_CONFIG_DIR:-$HOME_/verify-run/local}
VENV=${CSDK_VENV:-$HOME_/verify-venv}
export PATH=$VENV/bin:$PATH
PY=$VENV/bin/python
for db in ${@:-cubrid mimer iris}; do
  d=$WORK/tc/$db
  rm -rf $d; mkdir -p $d
  cp $ROOT/$db/*.py $ROOT/$db/requirements.txt $d/
  [ -d $ROOT/$db/drivers ] && cp -r $ROOT/$db/drivers $d/
  cp $CONFIGS/$db.config.json $d/configuration.json; chmod 600 $d/configuration.json
  cd $d
  s=$(date +%s)
  $PY connector.py > $WORK/tc/$db.log 2>&1
  echo "$db exit=$? seconds=$(( $(date +%s)-s )) succeeded=$(grep -c 'SYNC SUCCEEDED' $WORK/tc/$db.log)"
  rm -f configuration.json
done
echo TC-DONE
