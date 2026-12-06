#!/bin/sh
# Подача корпуса в поток hw6:events (TECHNICAL.md §5–§6).
#
#   sh data/feed_corpus.sh data/history/events.jsonl.gz --from 2015-01-05 --to 2016-09-26
#   sh data/feed_corpus.sh data/history/events.jsonl.gz --from 2016-08-22 --to 2016-10-31 --scale 4
#   sh data/feed_corpus.sh data/proxy/events.jsonl.gz --from 2017-01-02 --to 2017-01-09
#   python3 data/tools/week_events.py --prefix r-pol-0 --week 2015-01-05 --error 5000 | sh data/feed_corpus.sh --stdin
#
# Пути — относительно hw6/ (каталог compose.yaml); сам скрипт можно звать из
# любого каталога. Файл — .jsonl или .jsonl.gz (--stdin: события из канала).
# События с START <= date < TO подаются по одному XADD с полем payload;
# --scale K умножает trip_count на целое K (event_id не меняется). Готовность
# групп и граница обработки — отдельно: XINFO GROUPS hw6:events и
# GET /stream/status. Ключи: --redis <сервис> (по умолчанию redis),
# --stream <имя> (по умолчанию hw6:events).
set -eu

project_dir=$(cd "$(dirname "$0")/.." && pwd)
redis_service=redis
stream=hw6:events
source=""
from_date=""
to_date=""
scale=1

usage() {
    sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --stdin) source="-" ;;
        --redis) shift; redis_service=$1 ;;
        --stream) shift; stream=$1 ;;
        --from) shift; from_date=$1 ;;
        --to) shift; to_date=$1 ;;
        --scale) shift; scale=$1 ;;
        -h|--help) usage 0 ;;
        -*)
            printf '%s\n' "feed_corpus.sh: неизвестный ключ $1" >&2
            usage 2
            ;;
        *)
            if [ -n "$source" ]; then
                printf '%s\n' "feed_corpus.sh: один источник на вызов ($source, $1)" >&2
                exit 2
            fi
            source=$1
            ;;
    esac
    shift
done
[ -n "$source" ] || usage 2
case "$scale" in
    ''|*[!0-9]*) printf '%s\n' "feed_corpus.sh: --scale должен быть целым ≥ 0, получено '$scale'" >&2; exit 2 ;;
esac
if [ "$source" != "-" ]; then
    [ -f "$source" ] || [ -f "$project_dir/$source" ] || {
        printf '%s\n' "feed_corpus.sh: нет файла $source (укажите путь относительно hw6/)" >&2; exit 2; }
    [ -f "$source" ] || source="$project_dir/$source"
fi

command -v docker >/dev/null 2>&1 || { printf '%s\n' "feed_corpus.sh: нет docker" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { printf '%s\n' "feed_corpus.sh: нет python3" >&2; exit 2; }

# Команды XADD redis-cli читает из канала: один процесс на весь корпус.
# payload в одинарных кавычках — JSON их не содержит.
export HW6_FEED_SOURCE=$source HW6_FEED_FROM=$from_date HW6_FEED_TO=$to_date HW6_FEED_SCALE=$scale HW6_FEED_STREAM=$stream
python3 - <<'PY' | docker compose --project-directory "$project_dir" exec -T "$redis_service" redis-cli \
    | awk 'END {printf "feed_corpus.sh: подано %d записей в %s\n", NR, ENVIRON["HW6_FEED_STREAM"]}'
import gzip, json, os, sys

source, start, end, scale, stream = (
    os.environ[k] for k in ("HW6_FEED_SOURCE", "HW6_FEED_FROM", "HW6_FEED_TO", "HW6_FEED_SCALE", "HW6_FEED_STREAM")
)
scale = int(scale)
if source == "-":
    raw = sys.stdin.buffer
else:
    raw = gzip.open(source, "rb") if source.endswith(".gz") else open(source, "rb")
count = 0
with raw:
    for line in raw:
        line = line.strip()
        if not line:
            continue
        event = json.loads(line)
        if start and event["date"] < start:
            continue
        if end and event["date"] >= end:
            continue
        if scale != 1:
            event["trip_count"] = event["trip_count"] * scale
        payload = json.dumps(event, separators=(",", ":"))
        assert "'" not in payload
        sys.stdout.write("XADD %s * payload '%s'\n" % (stream, payload))
        count += 1
if count == 0:
    sys.stderr.write("feed_corpus.sh: в диапазоне нет событий\n")
PY
