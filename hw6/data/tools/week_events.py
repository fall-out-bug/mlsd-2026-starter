#!/usr/bin/env python3
"""События недели из сохранённых прогнозов — «плохая/хорошая» неделя (scenarios: quality, launch_policy).

    python3 data/tools/week_events.py --prefix r-pol-0 --week 2015-01-05 --error 5000 \
        | sh data/feed_corpus.sh --stdin

Для каждого среза i (порядок slices.json) читает GET /forecasts/<prefix>-<i>,
берёт сохранённое value и печатает одно событие: первый.zone среза, дата
week + 3 (day_offset), trip_count = max(0, round(value) + error). Спрос среза
за неделю становится round(value) + error, поэтому MAE по таким фактам равна
error ± 0.5 независимо от модели: точное значение считается системой по
сохранённым value. --error 0 — «хорошая» неделя (MAE ≈ 0.2). Вывод — JSONL
схемы §6; событие датировано week + 3 ≥ closed_until (если неделя ещё не
закрыта) — подавать до закрытия.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

SCENARIO_PREFIX = "e-"


def main() -> int:
    parser = argparse.ArgumentParser(description="События недели из сохранённых прогнозов")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--prefix", required=True, help="request_id = <prefix>-<i>")
    parser.add_argument("--week", required=True, help="понедельник, as_of прогнозов")
    parser.add_argument("--error", type=int, required=True, help="прибавка к round(value); 0 — хорошая неделя")
    parser.add_argument("--day-offset", type=int, default=3)
    parser.add_argument("--slices", type=Path, default=Path(__file__).resolve().parents[1] / "slices.json")
    parser.add_argument("--event-id-prefix", default=None, help="по умолчанию e-<prefix>")
    args = parser.parse_args()
    slices = json.loads(args.slices.read_text(encoding="utf-8"))["slices"]
    week = date.fromisoformat(args.week)
    day = (week + timedelta(days=args.day_offset)).isoformat()
    prefix = args.event_id_prefix or SCENARIO_PREFIX + args.prefix
    missing = []
    for index, (slice_name, zones) in enumerate(slices.items()):
        request_id = f"{args.prefix}-{index}"
        try:
            with urllib.request.urlopen(f"{args.base_url}/forecasts/{request_id}", timeout=15) as response:
                row = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            missing.append(f"{request_id}: HTTP {error.code}")
            continue
        if row.get("status") != "ok" or not isinstance(row.get("value"), (int, float)):
            missing.append(f"{request_id}: status {row.get('status')!r}")
            continue
        if row.get("target_week_start") != args.week:
            missing.append(f"{request_id}: target_week_start {row.get('target_week_start')!r} ≠ {args.week}")
            continue
        print(json.dumps({"event_id": f"{prefix}-{index}", "zone_id": zones[0], "date": day, "trip_count": max(0, round(row["value"]) + args.error)}, separators=(",", ":")))
    if missing:
        print("week_events.py: без сохранённого ok-прогноза: " + "; ".join(missing), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
