#!/bin/bash
# Deploy one or more connector folders from the repo to their Fivetran connections.
# Usage: deploy/deploy.sh h2 cubrid ...      (run from anywhere)
# Needs: the fivetran CLI (fivetran-cli 1.1.x, run `pip install fivetran-connector-sdk` in a venv and put it on PATH
# or set FIVETRAN=/path/to/fivetran), FIVETRAN_API_KEY and FIVETRAN_DESTINATION_NAME in the environment,
# and one config file per database in $CONFIG_DIR (default deploy/local/, git-ignored): <db>.config.json.
# The config is passed from outside the project folder on purpose: `fivetran deploy` zips the project folder,
# so a config inside it would be uploaded as code.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
FIVETRAN="${FIVETRAN:-fivetran}"
CONFIG_DIR="${CONFIG_DIR:-$HERE/local}"
for db in "$@"; do
  echo "$(date -u +%H:%M:%S) deploying $db"
  (cd "$REPO" && "$FIVETRAN" deploy "$db" --destination "$FIVETRAN_DESTINATION_NAME" --connection "auto_$db" \
    --configuration "$CONFIG_DIR/$db.config.json" --python-version 3.12 --yes 2>&1 | tail -6)
  echo "$(date -u +%H:%M:%S) $db deploy exit=${PIPESTATUS[0]}"
done
echo DEPLOY-DONE
