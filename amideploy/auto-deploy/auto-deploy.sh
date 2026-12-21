#!/usr/bin/env bash
# Deploys ami-connect's main branch on this Airflow server when it is safe to.
#
#   auto-deploy.sh                 deploy origin/main if it moved and every check passes
#   auto-deploy.sh --check <ref>   run the checks on <ref> and change nothing
#
# A systemd timer runs the first form every few minutes. A new version is deployed only when
# docker is running, the change needs no restart, no DAG run is in progress, and the DAG
# folder of the new version loads inside the scheduler container. A version that fails a check
# is refused once, with an alert, and left alone until main moves again.
#
# Written in 2026; review before use.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="/home/ec2-user/build/repo"
CONTAINER="airflow-scheduler"
STATE_DIR="$HERE/state"
LOG_FILE="$HERE/auto-deploy.log"
ALERT_TOPIC_ARN=""
ALERT_REGION="us-west-2"
# Optional settings: ALERT_TOPIC_ARN, ALERT_REGION
if [[ -f "$HERE/auto-deploy.env" ]]; then
    # shellcheck source=/dev/null
    source "$HERE/auto-deploy.env"
fi

MODE="deploy"
TARGET_REF="origin/main"
if [[ "${1:-}" == "--check" ]]; then
    MODE="check"
    TARGET_REF="${2:?Usage: auto-deploy.sh --check <ref>}"
elif [[ $# -gt 0 ]]; then
    echo "Usage: auto-deploy.sh [--check <ref>]" >&2
    exit 2
fi

mkdir -p "$STATE_DIR"

log() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) [$MODE] $*" | tee -a "$LOG_FILE"
}

alert() {
    # $1 subject, $2 message. An alert that cannot be sent must not stop the script.
    if [[ -n "$ALERT_TOPIC_ARN" ]]; then
        aws sns publish --region "$ALERT_REGION" --topic-arn "$ALERT_TOPIC_ARN" \
            --subject "$1" --message "$2" >/dev/null 2>&1 ||
            log "could not send the alert: $1"
    fi
}

# One run at a time
exec 9>"$HERE/lock"
flock -n 9 || exit 0

git -C "$REPO_DIR" fetch --quiet origin
LIVE="$(git -C "$REPO_DIR" rev-parse HEAD)"
NEW="$(git -C "$REPO_DIR" rev-parse --verify --quiet "${TARGET_REF}^{commit}")" || {
    log "no such version: $TARGET_REF"
    exit 2
}
SHORT="${NEW:0:12}"

if [[ "$MODE" == "deploy" ]]; then
    [[ "$LIVE" == "$NEW" ]] && exit 0
    # Refused before: wait for main to move
    [[ "$(cat "$STATE_DIR/refused" 2>/dev/null || true)" == "$NEW" ]] && exit 0
fi

refuse() {
    # $1 why. In check mode this only reports.
    log "REFUSED $SHORT: $1"
    if [[ "$MODE" == "deploy" ]]; then
        echo "$NEW" >"$STATE_DIR/refused"
        alert "ami-connect: a new version was not deployed" \
            "The Airflow server did not deploy ami-connect version $SHORT and stays on ${LIVE:0:12}. Reason: $1"
    fi
    exit 1
}

# With docker stopped, any docker command would start it and every container with it.
if [[ "$(systemctl is-active docker)" != "active" ]]; then
    [[ "$MODE" == "check" ]] && log "docker is not running: nothing was checked"
    exit 0
fi

# Changes to the image or to how the containers are started need a deploy with restart.
if ! git -C "$REPO_DIR" diff --quiet "$LIVE" "$NEW" -- requirements.txt amideploy/deploy; then
    refuse "requirements.txt or amideploy/deploy changed, which needs a deploy with restart (bash ./deploy.sh <environment> restart)."
fi

# A task of a run in progress starts on whatever code is there, so wait for a quiet server.
if [[ "$MODE" == "deploy" ]]; then
    ACTIVE_RUNS="$(sudo docker exec -i "$CONTAINER" timeout 120 python -P - <"$HERE/active_dag_runs.py" 2>/dev/null | tail -n 1 || true)"
    if ! [[ "$ACTIVE_RUNS" =~ ^[0-9]+$ ]]; then
        log "could not count the DAG runs in progress; trying again later"
        exit 0
    fi
    if [[ "$ACTIVE_RUNS" != "0" ]]; then
        if [[ "$(cat "$STATE_DIR/waiting" 2>/dev/null || true)" != "$NEW" ]]; then
            echo "$NEW" >"$STATE_DIR/waiting"
            log "waiting to deploy $SHORT: $ACTIVE_RUNS DAG run(s) in progress"
        fi
        exit 0
    fi
fi

# Load the new version's DAG folder inside the scheduler container, beside the running one.
STAGE_HOST="$(mktemp -d)"
STAGE_IN_CONTAINER="/tmp/ami-connect-stage-$SHORT"
cleanup() {
    rm -rf "$STAGE_HOST"
    sudo docker exec -u root "$CONTAINER" rm -rf "$STAGE_IN_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

git -C "$REPO_DIR" archive "$NEW" amicontrol/dags amiadapters | tar -x -C "$STAGE_HOST"
# The containers run as another user, which has to be able to read the copy
chmod -R a+rX "$STAGE_HOST"
sudo docker exec -u root "$CONTAINER" rm -rf "$STAGE_IN_CONTAINER"
sudo docker cp "$STAGE_HOST" "$CONTAINER:$STAGE_IN_CONTAINER" >/dev/null

set +e
LOAD_OUTPUT="$(sudo docker exec -i \
    -e "PYTHONPATH=$STAGE_IN_CONTAINER:$STAGE_IN_CONTAINER/amicontrol:/opt/airflow" \
    -e "AIRFLOW__CORE__DAGS_FOLDER=$STAGE_IN_CONTAINER/amicontrol/dags" \
    -e "PYTHONDONTWRITEBYTECODE=1" \
    "$CONTAINER" timeout 300 python -P - "$STAGE_IN_CONTAINER" <"$HERE/dag_folder_load.py" 2>&1)"
LOAD_STATUS=$?
set -e
# Airflow and its libraries log around the report, so take the report by its markers
LOAD_REPORT="$(echo "$LOAD_OUTPUT" | sed -n '/^=== DAG FOLDER LOAD ===$/,/^=== END ===$/p' | sed '1d;$d')"
if [[ $LOAD_STATUS -ne 0 ]]; then
    refuse "its DAG folder does not load on the server (status $LOAD_STATUS): $(echo "${LOAD_REPORT:-$LOAD_OUTPUT}" | tail -n 25)"
fi
log "$SHORT: $(echo "$LOAD_REPORT" | tail -n 1)"

if [[ "$MODE" == "check" ]]; then
    log "CHECK PASSED $SHORT (live is ${LIVE:0:12}); nothing was changed"
    exit 0
fi

git -C "$REPO_DIR" reset --quiet --hard "$NEW"
rm -f "$STATE_DIR/waiting"
log "DEPLOYED $SHORT (was ${LIVE:0:12})"

# The scheduler reads the folder again within a minute. If it reports import errors, go back.
sleep 90
IMPORT_ERRORS="$(sudo docker exec "$CONTAINER" timeout 120 airflow dags list-import-errors -o json 2>/dev/null || true)"
if echo "$IMPORT_ERRORS" | grep -q '"filepath"'; then
    git -C "$REPO_DIR" reset --quiet --hard "$LIVE"
    log "ROLLED BACK to ${LIVE:0:12}"
    refuse "Airflow reported import errors after the deploy, so the server was put back on ${LIVE:0:12}: $(echo "$IMPORT_ERRORS" | head -c 1500)"
fi
echo "$NEW $(date -u +%Y-%m-%dT%H:%M:%SZ)" >"$STATE_DIR/deployed"
log "confirmed $SHORT: Airflow reports no import errors"
