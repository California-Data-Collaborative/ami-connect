#!/usr/bin/env bash
# Deploys ami-connect's main branch on this Airflow server when it is safe to.
#
#   auto-deploy.sh                 deploy origin/main if it moved and every check passes
#   auto-deploy.sh --check <ref>   run the checks on <ref> and change nothing
#
# A systemd timer runs the first form every few minutes. A new version is deployed only when
# docker is running, the change needs no restart and no SQL run by hand, nothing is in
# progress in Airflow, and the DAG folder of the new version loads inside the scheduler
# container. After the deploy the
# live folder is loaded once more, and the server goes back to the version before if that
# fails.
#
# A version is refused, or taken back, only when it fails to load at a moment when the version
# before it loads. Anything else (a check that cannot run, an outage that breaks both
# versions) is tried again on the next run, with one alert if it lasts for hours. A refused
# version is refused once, with an alert, and left alone until main moves again.
#
# Written in 2026; review before use.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="/home/ec2-user/build/repo"
CONTAINER="airflow-scheduler"
# Where the container sees the live amicontrol/dags and amiadapters
LIVE_ROOT="/opt/airflow"
STATE_DIR="$HERE/state"
LOG_FILE="$HERE/auto-deploy.log"
ALERT_TOPIC_ARN=""
ALERT_REGION="us-west-2"
# One alert when a version has waited this long for a quiet server. The daily loads take
# about nine hours.
WAIT_ALERT_HOURS=16
# One alert when a check has not been able to run for this long.
STUCK_ALERT_HOURS=2
# Optional settings: ALERT_TOPIC_ARN, ALERT_REGION, WAIT_ALERT_HOURS, STUCK_ALERT_HOURS
if [[ -f "$HERE/auto-deploy.env" ]]; then
    # shellcheck source=/dev/null
    source "$HERE/auto-deploy.env"
fi
OUTBOX_DIR="$STATE_DIR/alerts"

MODE="deploy"
TARGET_REF="origin/main"
if [[ "${1:-}" == "--check" ]]; then
    MODE="check"
    TARGET_REF="${2:?Usage: auto-deploy.sh --check <ref>}"
elif [[ $# -gt 0 ]]; then
    echo "Usage: auto-deploy.sh [--check <ref>]" >&2
    exit 2
fi

mkdir -p "$STATE_DIR" "$OUTBOX_DIR"

log() {
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) [$MODE] $*" | tee -a "$LOG_FILE"
}

# Alerts go through an outbox, so that one that cannot be sent now is sent by a later run.
send_alerts() {
    [[ -n "$ALERT_TOPIC_ARN" ]] || return 0
    local file subject
    for file in "$OUTBOX_DIR"/alert.*; do
        [[ -f "$file" ]] || continue
        subject="$(head -n 1 "$file")"
        if aws sns publish --region "$ALERT_REGION" --topic-arn "$ALERT_TOPIC_ARN" \
            --subject "$subject" --message "$(tail -n +2 "$file")" >/dev/null 2>&1; then
            rm -f "$file"
        else
            log "could not send an alert, and will try again: $subject"
        fi
    done
}

alert() {
    # $1 subject, $2 message
    [[ -n "$ALERT_TOPIC_ARN" ]] || return 0
    local file
    file="$(mktemp "$OUTBOX_DIR/alert.XXXXXX")"
    printf '%s\n%s\n' "$1" "${2:0:6000}" >"$file"
    send_alerts
}

stalled() {
    # $1 kind (fetch, count, wait, check, reset or verify), $2 the version it is stuck on, or "-",
    # $3 hours before one alert, $4 what is stuck. Logs it the first time, and alerts once if
    # it lasts. Waiting and checking are recorded against the live version, so that a new
    # merge does not start the clock again.
    if [[ "$MODE" != "deploy" ]]; then
        log "$4"
        return 0
    fi
    local file="$STATE_DIR/stalled-$1" now key="" first="" alerted=""
    now="$(date +%s)"
    if [[ -f "$file" ]]; then
        read -r key first alerted <"$file" || true
    fi
    if [[ "$key" != "$2" || ! "$first" =~ ^[0-9]+$ ]]; then
        echo "$2 $now 0" >"$file"
        log "$4"
    elif [[ "$alerted" == "0" ]] && ((now - first >= $3 * 3600)); then
        echo "$2 $first 1" >"$file"
        log "for more than $3 hours: $4"
        alert "ami-connect: automatic deploys are stuck" \
            "For more than $3 hours on the Airflow server: $4"
    fi
}

progress() {
    # $1 kind. It is no longer stuck.
    rm -f "$STATE_DIR/stalled-$1"
}

refuse() {
    # $1 version, $2 the version the server stays on, $3 why. In check mode this only reports.
    log "REFUSED ${1:0:12}: $3"
    if [[ "$MODE" == "deploy" ]]; then
        echo "$1" >"$STATE_DIR/refused"
        progress count
        progress wait
        progress check
        progress verify
        alert "ami-connect: a new version was not deployed" \
            "The Airflow server did not deploy ami-connect version ${1:0:12} and stays on ${2:0:12}. It will not try this version again. Reason: $3"
    fi
    exit 1
}

docker_is_running() {
    [[ "$(systemctl is-active docker 2>/dev/null || true)" == "active" ]]
}

# With docker stopped, any docker command would start it and every container with it, so
# every docker command goes through here.
dk() {
    docker_is_running || return 125
    sudo docker "$@"
}

count_in_progress() {
    # Sets IN_PROGRESS and IN_PROGRESS_NAMES. Returns 1 when Airflow gave no answer.
    local out
    out="$(dk exec -i "$CONTAINER" timeout 120 python -P - <"$HERE/active_dag_runs.py" 2>/dev/null)" || return 1
    IN_PROGRESS="$(echo "$out" | tail -n 1)"
    [[ "$IN_PROGRESS" =~ ^[0-9]+$ ]] || return 1
    IN_PROGRESS_NAMES="$(echo "$out" | sed -n 's/^in progress: //p' | head -n 20 | paste -sd ' ' - || true)"
    return 0
}

HOST_TMP="$(mktemp -d)"
STAGED=()
cleanup() {
    rm -rf "$HOST_TMP"
    local path
    for path in ${STAGED[@]+"${STAGED[@]}"}; do
        dk exec -u root "$CONTAINER" rm -rf "$path" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT

stage() {
    # Copies the two folders of version $1 into the container. Sets STAGE_PATH. Returns 1
    # when it cannot.
    local sha="$1" host
    host="$HOST_TMP/${sha:0:12}"
    STAGE_PATH="/tmp/ami-connect-stage-${sha:0:12}"
    if [[ ${#STAGED[@]} -eq 0 ]]; then
        # Copies that a run which was stopped left behind
        dk exec -u root "$CONTAINER" sh -c 'rm -rf /tmp/ami-connect-stage-*' >/dev/null 2>&1 || return 1
    fi
    rm -rf "$host"
    mkdir -p "$host" || return 1
    git -C "$REPO_DIR" archive "$sha" amicontrol/dags amiadapters | tar -x -C "$host" || return 1
    # The containers run as another user, which has to be able to read the copy
    chmod -R a+rX "$host" || return 1
    dk exec -u root "$CONTAINER" rm -rf "$STAGE_PATH" >/dev/null 2>&1 || return 1
    STAGED+=("$STAGE_PATH")
    dk cp "$host" "$CONTAINER:$STAGE_PATH" >/dev/null 2>&1 || return 1
}

load() {
    # Loads the DAG folder under $1 inside the container: a staged copy, or the live one.
    # Sets LOAD_REPORT. Returns 0 when it loads, 1 when it has errors, and 2 when the check
    # did not finish.
    local root="$1" output status=0
    output="$(dk exec -i \
        -e "PYTHONPATH=$root:$root/amicontrol:/opt/airflow" \
        -e "AIRFLOW__CORE__DAGS_FOLDER=$root/amicontrol/dags" \
        -e "PYTHONDONTWRITEBYTECODE=1" \
        "$CONTAINER" timeout 300 python -P - "$root" <"$HERE/dag_folder_load.py" 2>&1)" || status=$?
    # Airflow and its libraries log around the report, so take the report by its markers
    LOAD_REPORT="$(echo "$output" | sed -n '/^=== DAG FOLDER LOAD ===$/,/^=== END ===$/p' | sed '1d;$d')"
    if [[ -n "$LOAD_REPORT" && $status -eq 0 ]]; then
        return 0
    elif [[ -n "$LOAD_REPORT" && $status -eq 1 ]]; then
        return 1
    fi
    LOAD_REPORT="status $status: $(echo "$output" | tail -n 5)"
    return 2
}

verify() {
    # After a deploy of version $1 over version $2: loads the live folder. Confirms the
    # deploy, takes it back, or leaves state/pending for a later run and ends this one.
    local new="$1" old="$2" rc=0 old_rc=0 new_report
    if [[ "$(git -C "$REPO_DIR" rev-parse HEAD)" != "$new" ]]; then
        log "the server is no longer on ${new:0:12}, so there is nothing to confirm"
        rm -f "$STATE_DIR/pending"
        progress verify
        return 0
    fi
    load "$LIVE_ROOT" || rc=$?
    if [[ $rc -eq 0 ]]; then
        echo "$new $(date -u +%Y-%m-%dT%H:%M:%SZ)" >"$STATE_DIR/deployed"
        rm -f "$STATE_DIR/pending"
        progress verify
        log "confirmed ${new:0:12}: $(echo "$LOAD_REPORT" | tail -n 1)"
        return 0
    fi
    new_report="$LOAD_REPORT"
    if [[ $rc -eq 1 ]]; then
        # Blame the new version only if the one before it loads right now, and the new one
        # then fails a second time
        if stage "$old"; then
            load "$STAGE_PATH" || old_rc=$?
        else
            old_rc=2
        fi
        if [[ $old_rc -eq 0 ]]; then
            rc=0
            load "$LIVE_ROOT" || rc=$?
            if [[ $rc -eq 0 ]]; then
                echo "$new $(date -u +%Y-%m-%dT%H:%M:%SZ)" >"$STATE_DIR/deployed"
                rm -f "$STATE_DIR/pending"
                progress verify
                log "confirmed ${new:0:12} on a second load: $(echo "$LOAD_REPORT" | tail -n 1)"
                return 0
            fi
            new_report="$LOAD_REPORT"
        fi
        if [[ $old_rc -eq 0 && $rc -eq 1 && "$(git -C "$REPO_DIR" rev-parse HEAD)" == "$new" ]]; then
            if git -C "$REPO_DIR" reset --quiet --hard "$old"; then
                log "ROLLED BACK to ${old:0:12}"
                rm -f "$STATE_DIR/pending"
                refuse "$new" "$old" "its DAG folder does not load once deployed, while the version before it loads, so the server was put back on ${old:0:12}: $(echo "$new_report" | tail -n 25)"
            fi
            new_report="the version before it loads, and git could not put the server back on it. $new_report"
        fi
    fi
    stalled verify "$new" "$STUCK_ALERT_HOURS" \
        "version ${new:0:12} is deployed, and its DAG folder could not be confirmed to load: $(echo "$new_report" | tail -n 5)"
    exit 0
}

# One run at a time
exec 9>"$HERE/lock"
if ! flock -n 9; then
    if [[ "$MODE" == "check" ]]; then
        echo "another run holds the lock: nothing was checked" >&2
        exit 3
    fi
    exit 0
fi

[[ "$MODE" == "deploy" ]] && send_alerts

if ! docker_is_running; then
    [[ "$MODE" == "check" ]] && log "docker is not running: nothing was checked"
    exit 0
fi

# A deploy from an earlier run that was not confirmed comes first
if [[ "$MODE" == "deploy" && -f "$STATE_DIR/pending" ]]; then
    PENDING_NEW=""
    PENDING_OLD=""
    read -r PENDING_NEW PENDING_OLD <"$STATE_DIR/pending" || true
    if [[ "$PENDING_NEW" =~ ^[0-9a-f]{40}$ && "$PENDING_OLD" =~ ^[0-9a-f]{40}$ ]]; then
        verify "$PENDING_NEW" "$PENDING_OLD"
    else
        rm -f "$STATE_DIR/pending"
    fi
fi

if ! timeout 120 git -C "$REPO_DIR" fetch --quiet origin 2>/dev/null; then
    stalled fetch "-" "$STUCK_ALERT_HOURS" "git fetch from origin fails, so no new version can be seen"
    [[ "$MODE" == "check" ]] && exit 3
    exit 0
fi
progress fetch

LIVE="$(git -C "$REPO_DIR" rev-parse HEAD)"
NEW="$(git -C "$REPO_DIR" rev-parse --verify --quiet "${TARGET_REF}^{commit}")" || {
    log "no such version: $TARGET_REF"
    exit 2
}
SHORT="${NEW:0:12}"

if [[ "$MODE" == "deploy" ]]; then
    if [[ "$LIVE" == "$NEW" ]]; then
        progress count
        progress wait
        progress check
        exit 0
    fi
    # Refused before: wait for main to move
    [[ "$(cat "$STATE_DIR/refused" 2>/dev/null || true)" == "$NEW" ]] && exit 0
fi

# Changes to the image or to how the containers are started need a deploy with restart. The
# files in sql/ are run against Snowflake by a person, and code that needs them must not arrive
# first. Either one holds this version and every later one, until someone deploys by hand.
HOLD=""
HOLD_FOR=""
if ! git -C "$REPO_DIR" diff --quiet "$LIVE" "$NEW" -- requirements.txt amideploy/deploy; then
    HOLD="requirements.txt or amideploy/deploy changed, which needs a deploy with restart (bash ./deploy.sh <environment> restart). "
    HOLD_FOR="restart"
fi
if ! git -C "$REPO_DIR" diff --quiet "$LIVE" "$NEW" -- sql; then
    HOLD+="sql/ changed. Someone has to run the new SQL against Snowflake first, and then deploy by hand (bash ./deploy.sh <environment>). "
    HOLD_FOR+="sql"
fi
if [[ -n "$HOLD" ]]; then
    if [[ "$MODE" == "deploy" ]]; then
        if [[ "$(cat "$STATE_DIR/held" 2>/dev/null || true)" == "$LIVE $HOLD_FOR" ]]; then
            # The alert for this hold was sent when it began: later versions add none, unless
            # they change what has to be done by hand (a restart on top of SQL, or SQL on top
            # of a restart)
            echo "$NEW" >"$STATE_DIR/refused"
            log "HELD $SHORT: ${HOLD}The server stays on ${LIVE:0:12} until that deploy by hand."
            exit 0
        fi
        echo "$LIVE $HOLD_FOR" >"$STATE_DIR/held"
    fi
    refuse "$NEW" "$LIVE" "${HOLD}Every later version is held as well until that deploy by hand."
fi

quiet_or_wait() {
    # Ends the run, to try again later, unless nothing is in progress in Airflow. A task of
    # a run in progress starts on whatever code is there.
    if ! count_in_progress; then
        stalled count "$LIVE" "$STUCK_ALERT_HOURS" \
            "Airflow did not say what is in progress, so version $SHORT is not deployed yet"
        exit 0
    fi
    progress count
    if [[ "$IN_PROGRESS" != "0" ]]; then
        stalled wait "$LIVE" "$WAIT_ALERT_HOURS" \
            "version $SHORT is waiting to be deployed: $IN_PROGRESS run(s) or task(s) in progress in Airflow ($IN_PROGRESS_NAMES)"
        exit 0
    fi
    progress wait
}

[[ "$MODE" == "deploy" ]] && quiet_or_wait

# Load the new version's DAG folder inside the scheduler container, beside the running one.
RC=0
if stage "$NEW"; then
    load "$STAGE_PATH" || RC=$?
else
    RC=2
    LOAD_REPORT="could not copy the version into the container"
fi
if [[ $RC -eq 1 ]]; then
    # Blame the new version only if the live one loads right now, and the new one then fails
    # a second time: one failed read of the configuration can fail a single load.
    NEW_REPORT="$LOAD_REPORT"
    LIVE_RC=0
    load "$LIVE_ROOT" || LIVE_RC=$?
    if [[ $LIVE_RC -eq 0 ]]; then
        RC=0
        load "$STAGE_PATH" || RC=$?
        if [[ $RC -eq 1 ]]; then
            refuse "$NEW" "$LIVE" "its DAG folder does not load on the server, while the live version's does: $(echo "$LOAD_REPORT" | tail -n 25)"
        fi
    else
        RC=2
        LOAD_REPORT="the live version does not load either, so the new one is not blamed. $(echo "$NEW_REPORT" | tail -n 5)"
    fi
fi
if [[ $RC -ne 0 ]]; then
    stalled check "$LIVE" "$STUCK_ALERT_HOURS" \
        "the check of version $SHORT did not finish, and will be tried again: $LOAD_REPORT"
    [[ "$MODE" == "check" ]] && exit 3
    exit 0
fi
progress check
log "$SHORT: $(echo "$LOAD_REPORT" | tail -n 1)"

if [[ "$MODE" == "check" ]]; then
    log "CHECK PASSED $SHORT (live is ${LIVE:0:12}); nothing was changed"
    exit 0
fi

# The checks took a few minutes: look again before changing anything
quiet_or_wait
if [[ "$(git -C "$REPO_DIR" rev-parse HEAD)" != "$LIVE" ]]; then
    log "the server's version changed during the checks; starting over on the next run"
    exit 0
fi

echo "$NEW $LIVE" >"$STATE_DIR/pending"
if ! git -C "$REPO_DIR" reset --quiet --hard "$NEW"; then
    # Its own record: "progress check" above would clear the one for the checks on every run
    rm -f "$STATE_DIR/pending"
    git -C "$REPO_DIR" reset --quiet --hard "$LIVE" || true
    stalled reset "$LIVE" "$STUCK_ALERT_HOURS" \
        "git could not move the server's checkout to version $SHORT, and will try again. $REPO_DIR may hold files of both versions (git status)."
    exit 0
fi
progress reset
log "DEPLOYED $SHORT (was ${LIVE:0:12})"
verify "$NEW" "$LIVE"
