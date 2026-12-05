#!/usr/bin/env bash
# Single master cron entry point (run every minute: * * * * *)
# Example Zone.ee path: [[$D2ND_A]]/myCron/myCronBootstrap.sh

set -u

BASEDIR="$(cd "$(dirname "$0")" && pwd)"

for TZ_FILE in "$BASEDIR/config.local.jsonc" "$BASEDIR/config.jsonc"; do
    if [ -f "$TZ_FILE" ]; then
        TZ_CFG="$(sed -n 's/^[[:space:]]*"timezone"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$TZ_FILE" | head -n 1)"
        if [ -n "$TZ_CFG" ]; then
            export TZ="$TZ_CFG"
            break
        fi
    fi
done

LOGDIR="$BASEDIR/logs"
LOGFILE="$LOGDIR/bootstrap-$(date +"%Y-%m").log"
mkdir -p "$LOGDIR"

if [ -z "${PYTHON:-}" ]; then
    if [ -x "/usr/bin/python3" ]; then
        PYTHON="/usr/bin/python3"
    else
        PYTHON="$(command -v python3 || command -v python)"
    fi
fi

cd "$BASEDIR" || exit 1

TMP_OUT="$(mktemp "${TMPDIR:-/tmp}/mycron.XXXXXX")"
trap 'rm -f "$TMP_OUT"' EXIT

START="$(date +%s.%N 2>/dev/null || date +%s)"
"$PYTHON" "$BASEDIR/mycron.py" tick > "$TMP_OUT" 2>&1
RETURN_CODE=$?
END="$(date +%s.%N 2>/dev/null || date +%s)"

if command -v bc >/dev/null 2>&1 && [[ "$START" == *.* ]]; then
    DIFF="$(echo "$END - $START" | bc)"
else
    DIFF="$(( ${END%.*} - ${START%.*} ))"
fi

echo "$(date +"%Y-%m-%d_%T") tick finished in ${DIFF}s (exit=$RETURN_CODE)" >> "$LOGFILE"

if [ "$RETURN_CODE" -ne 0 ]; then
    cat "$TMP_OUT"
fi

exit "$RETURN_CODE"
