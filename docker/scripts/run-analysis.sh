#!/bin/sh
set -eu

if [ -f /app/.container-env ]; then
  set -a
  . /app/.container-env
  set +a
fi

period="${1:-daily}"
days_arg=""
top="${TOP_DAILY:-30}"

case "$period" in
  daily)
    days_arg="--today"
    top="${TOP_DAILY:-30}"
    ;;
  weekly)
    days_arg="--days 7"
    top="${TOP_WEEKLY:-50}"
    ;;
  monthly)
    days_arg="--days 30"
    top="${TOP_MONTHLY:-100}"
    ;;
  *)
    echo "Usage: $0 daily|weekly|monthly" >&2
    exit 2
    ;;
esac

today="$(date +%Y%m%d)"
mkdir -p /app/output /app/logs

set -- /app/mysql_slowlog_analyzer.py ${SLOWLOG_PATH:-/app/slowlogs/*.log} \
  $days_arg \
  --out-csv "/app/output/slowlog_${period}_${today}.csv" \
  --out-professional-csv "/app/output/slowlog_${period}_top${top}_${today}.csv" \
  --out-professional-md "/app/output/slowlog_${period}_top${top}_${today}.md" \
  --top "$top" \
  --lang zh \
  --min-time "${MIN_TIME:-1}" \
  --jobs "${JOBS:-4}" \
  --loose-start \
  --stats

if [ "${EXCLUDE_DUMPS:-true}" = "true" ]; then
  set -- "$@" --exclude-dumps
fi

if [ -n "${ES_HOST:-}" ]; then
  set -- "$@" --es-host "$ES_HOST"
  [ -n "${ES_USER:-}" ] && set -- "$@" --es-user "$ES_USER"
  [ -n "${ES_PASSWORD:-}" ] && set -- "$@" --es-password "$ES_PASSWORD"
  [ -n "${ANALYZER_HOSTNAME:-${HOSTNAME:-}}" ] && set -- "$@" --es-hostname "${ANALYZER_HOSTNAME:-${HOSTNAME:-}}"
fi

echo "[$(date '+%Y-%m-%d %H:%M:%S')] running $period analysis"
python "$@"
