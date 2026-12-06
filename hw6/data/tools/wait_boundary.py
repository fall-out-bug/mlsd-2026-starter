#!/usr/bin/env python3
"""Ждёт границу обработки (TECHNICAL.md §7) и печатает GET /stream/status.

    python3 data/tools/wait_boundary.py [--base-url http://127.0.0.1:8080] [--timeout 600] \
        [--last-event-id <id>] [--last-request-id <id>] [--json]

Граница достигнута, когда last_event_id и last_request_id не меньше заданных
ID **и** events_pending = requests_pending = 0. Без ID достаточно нулевых
pending (удобно после подачи корпуса или пакета). ID записей печатает
`redis-cli XADD` (последняя поданная запись) или XRANGE.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request


def key(entry: str) -> tuple[int, int]:
    ms, _, seq = (entry or "0-0").partition("-")
    try:
        return int(ms), int(seq or 0)
    except ValueError:
        return 0, 0


def status(base_url: str) -> dict:
    with urllib.request.urlopen(base_url + "/stream/status", timeout=10) as response:
        return json.loads(response.read().decode("utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Ждать границу обработки HW6")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--last-event-id", default=None)
    parser.add_argument("--last-request-id", default=None)
    parser.add_argument("--json", action="store_true", help="напечатать статус машиной")
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout
    last: dict = {}
    while time.monotonic() < deadline:
        try:
            last = status(args.base_url)
        except (OSError, urllib.error.URLError, ValueError):
            time.sleep(1)
            continue
        ok = last.get("events_pending") == 0 and last.get("requests_pending") == 0
        if args.last_event_id is not None:
            ok = ok and key(last.get("last_event_id")) >= key(args.last_event_id)
        if args.last_request_id is not None:
            ok = ok and key(last.get("last_request_id")) >= key(args.last_request_id)
        if ok:
            print(json.dumps(last, ensure_ascii=False) if args.json else json.dumps(last, ensure_ascii=False, indent=1))
            return 0
        time.sleep(1)
    print("wait_boundary.py: граница не достигнута за %.0f с: %s" % (args.timeout, json.dumps(last, ensure_ascii=False)), file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
