#!/bin/sh
# Два stage-каталога для локального запуска — как на сервере (TECHNICAL.md §2):
#   <OUT>/input        request.json, slices.json, candidates/, train/events.jsonl  → HW6_INPUT_DIR
#   <OUT>/validation   только validation.json                                        → HW6_VALIDATION_DIR
# Обучающий контейнер не должен видеть validation-факты, поэтому каталоги разные.
#
#   sh data/tools/stage_input.sh [OUT]        # OUT по умолчанию /tmp/hw6-stage
# Затем из hw6/:
#   export HW6_INPUT_DIR=<OUT>/input HW6_VALIDATION_DIR=<OUT>/validation
set -eu
data_dir=$(cd "$(dirname "$0")/.." && pwd)
out=${1:-/tmp/hw6-stage}
[ -e "$out/input" ] && [ -e "$out/validation" ] && { printf '%s\n' "stage_input.sh: $out уже собран; удалите его, чтобы пересобрать" >&2; exit 2; }
mkdir -p "$out/input/train" "$out/input/candidates" "$out/validation"
cp "$data_dir/request.json" "$data_dir/slices.json" "$out/input/"
cp -R "$data_dir/candidates/." "$out/input/candidates/"
gzip -dc "$data_dir/train/events.jsonl.gz" > "$out/input/train/events.jsonl"
cp "$data_dir/validation.json" "$out/validation/"
printf '%s\n' "stage_input.sh: вход курса собран в $out" \
    "  HW6_INPUT_DIR=$out/input        ($(wc -l < "$out/input/train/events.jsonl") событий train/events.jsonl)" \
    "  HW6_VALIDATION_DIR=$out/validation" \
    "  sha256 train/events.jsonl: $(sha256sum "$out/input/train/events.jsonl" | cut -d' ' -f1)" \
    "  sha256 в request.json:   $(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["corpora_sha256"]["train"])' "$out/input/request.json")"
