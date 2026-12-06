#!/usr/bin/env python3
"""Открытые сценарии HW6 и независимые ожидания (``data/scenarios/`` и
``data/expected.json``). Только stdlib; вызывается из ``build_data.py``.

Каждый сценарий — последовательность шагов (операций над границами контракта
§15 и потоками §5). Ожидания считаются здесь же независимым «миром»
(:class:`World`) — воспроизведением правил §6–§12 по тексту контракта, а не по
коду проверяющего контроллера: исходы событий и счётчики, недельный спрос,
зрелость меток, MAE/RMSE по сохранённым прогнозам, сдвиг, алерты, правило
допуска. Значения прогнозов известны только для курсных кандидатов (фикстура
и два кандидата: артефакт — ``weights.json``); для собственной модели студента
ожидания структурные (статус, версия, неизменность, диапазон MAE).

Формат файла сценария: ``name``, ``class``, ``description``, ``question``,
``input`` (границы из ``request.json``), ``steps``. Шаги ожидания вложены в
сценарий и продублированы в ``expected.json`` по номеру шага.
"""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

import build_data as bd

WEEK = bd.WEEK
OBSERVED_FROM = bd.OBSERVED_FROM
REFERENCE_UNTIL = bd.REFERENCE_UNTIL
EVENT_FIELDS = ("event_id", "zone_id", "date", "trip_count")
REQUEST_FIELDS = ("request_id", "slice", "as_of")
STATUS_COUNTERS = (
    "received_total",
    "invalid_events",
    "conflicts",
    "closed_past_rejected",
    "duplicates",
    "attributed_new",
    "requests_invalid",
    "requests_conflict",
    "forecasts_written",
)
DRIFT_BINS = ((0, 0), (1, 999), (1000, 9999), (10000, 49999), (50000, None))
HISTOGRAM_UPPER = (0, 1000, 10000, 50000)
FIXTURE = ("course-fixture", "1")
SUITABLE = ("course-candidate", "2")
UNSUITABLE = ("course-candidate", "3")
STUDENT_MODEL = ("student-model", "1")  # имя условное: модель студента миру неизвестна

SLICE_SINGLE = "Zone 237: Upper East Side South"
ZONE_SINGLE = 237
SLICE_SECOND = "Zone 161: Midtown Center"
ZONE_SECOND = 161
SLICE_MULTI = "Manhattan: Harlem"
ZONES_MULTI = (41, 42, 74, 75)
SLICE_AIRPORTS = "Airports (JFK/LGA/EWR)"
ZONES_AIRPORTS = (1, 132, 138)
SLICE_EMPTY = "Manhattan: Islands"
SLICE_SMALL = "Borough: Staten Island"


def _iso(day: date) -> str:
    return day.isoformat()


def _parse_day(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.isoformat() == value else None


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def bin_index(value: float) -> int:
    for index, (low, high) in enumerate(DRIFT_BINS):
        if value >= low and (high is None or value <= high):
            return index
    raise ValueError(value)


def shares(counts: list[int]) -> list[float]:
    total = sum(counts)
    return [count / total for count in counts] if total else [0.0] * len(counts)


def half_l1(left: list[float], right: list[float]) -> float:
    return 0.5 * sum(abs(a - b) for a, b in zip(left, right, strict=True))


def histogram(values: list[float]) -> list[int]:
    counts = [0] * (len(HISTOGRAM_UPPER) + 1)
    for value in values:
        index = len(HISTOGRAM_UPPER)
        for position, upper in enumerate(HISTOGRAM_UPPER):
            if value <= upper:
                index = position
                break
        counts[index] += 1
    return counts


def admission(
    mae_candidate: float, mae_active: float, delta: float
) -> tuple[str, str | None]:
    """§11: допуск, если ``mae_candidate ≤ mae_active − delta`` (граница — допуск)."""
    if mae_candidate <= mae_active - delta + 1e-9:
        return "admit", None
    return "reject", "delta_not_met"


# ---------------------------------------------------------------------------
# Мир: независимое воспроизведение правил контракта
# ---------------------------------------------------------------------------


class World:
    def __init__(
        self,
        names: list[str],
        zones_of: dict[str, list[int]],
        weights: dict[tuple[str, str], dict[str, float]],
        policy: dict[str, Any],
    ) -> None:
        self.names = names
        self.zones_of = zones_of
        self.zone_to_slice = {zone: name for name in names for zone in zones_of[name]}
        self.weights = weights
        self.policy = policy
        self.now = OBSERVED_FROM
        self.closed_until = OBSERVED_FROM
        self.daily: dict[tuple[int, date], int] = {}
        self.weekly: dict[tuple[str, date], int] = {}
        self.identities: dict[str, tuple[int, str, int]] = {}
        self.counters = {name: 0 for name in STATUS_COUNTERS}
        self.since = {"received": 0, "invalid_events": 0}
        self.rejections: list[dict[str, Any]] = []
        self.requests: dict[str, dict[str, Any]] = {}
        self.request_records: dict[str, str] = {}
        self.saved: dict[str, dict[str, Any]] = {}
        self.version: tuple[str, str] | None = None
        self.previous: tuple[str, str] | None = None
        self.last_evaluation: dict[str, Any] | None = None
        self.alerts: list[dict[str, Any]] = []
        self.conflict_cursor = 0
        self.series_failures = 0
        self.last_rollback: dict[str, Any] | None = None

    def reset(self) -> None:
        """Чистая среда: начальные значения применяются только к ней (§1)."""
        self.now = OBSERVED_FROM
        self.closed_until = OBSERVED_FROM
        self.daily = {}
        self.weekly = {}
        self.identities = {}
        self.counters = {name: 0 for name in STATUS_COUNTERS}
        self.since = {"received": 0, "invalid_events": 0}
        self.rejections = []
        self.requests = {}
        self.request_records = {}
        self.saved = {}
        self.version = None
        self.previous = None
        self.last_evaluation = None
        self.alerts = []
        self.conflict_cursor = 0
        self.series_failures = 0
        self.last_rollback = None

    # -- время ---------------------------------------------------------------
    def time_valid(self, now: date, closed_until: date) -> bool:
        return (
            now >= self.now
            and closed_until >= self.closed_until
            and closed_until <= now
            and now <= bd.OBSERVED_UNTIL
        )

    def set_time(self, now: date, closed_until: date) -> bool:
        if not self.time_valid(now, closed_until):
            return False
        changed = now != self.now or closed_until != self.closed_until
        if changed:
            # Порядок §12: оценить закрывающееся окно input_quality, обнулить
            # счётчики, применить время, оценить остальные виды.
            self.open_alert(
                "input_quality",
                self.since["received"] >= 20
                and self.since["invalid_events"] / self.since["received"] >= 0.05,
                "warning",
            )
            self.since = {"received": 0, "invalid_events": 0}
            self.now, self.closed_until = now, closed_until
            self.evaluate()
        return changed

    # -- события -------------------------------------------------------------
    def apply_event(self, raw: Any) -> str:
        self.counters["received_total"] += 1
        self.since["received"] += 1
        event_id = raw.get("event_id") if isinstance(raw, dict) else None
        problem = self._event_problem(raw)
        if problem:
            self.counters["invalid_events"] += 1
            self.since["invalid_events"] += 1
            self._reject(
                "event",
                "invalid_event",
                event_id if isinstance(event_id, str) else None,
                problem,
            )
            return "invalid_event"
        assert isinstance(raw, dict)
        zone, day, count = raw["zone_id"], _parse_day(raw["date"]), raw["trip_count"]
        assert day is not None
        known = self.identities.get(raw["event_id"])
        if known is not None:
            if known == (zone, day.isoformat(), count):
                self.counters["duplicates"] += 1
                return "duplicate"
            self.counters["conflicts"] += 1
            self._reject("event", "conflict", raw["event_id"], "event_id")
            return "conflict"
        if day < self.closed_until:
            self.counters["closed_past_rejected"] += 1
            self._reject("event", "closed_past", raw["event_id"], None)
            return "closed_past"
        recorded = self.daily.get((zone, day))
        if recorded is not None and recorded != count:
            self.counters["conflicts"] += 1
            self._reject("event", "conflict", raw["event_id"], "daily_pair")
            return "conflict"
        self.identities[raw["event_id"]] = (zone, day.isoformat(), count)
        if recorded is None:
            self.daily[(zone, day)] = count
            key = (self.zone_to_slice[zone], bd.week_start(day))
            self.weekly[key] = self.weekly.get(key, 0) + count
        self.counters["attributed_new"] += 1
        return "accepted"

    def _event_problem(self, raw: Any) -> str | None:
        if not isinstance(raw, dict):
            return "payload_not_object"
        if set(raw) != set(EVENT_FIELDS):
            return "payload_fields"
        if not isinstance(raw["event_id"], str) or not raw["event_id"]:
            return "event_id_type"
        if not _is_int(raw["zone_id"]):
            return "zone_id_type"
        if raw["zone_id"] not in self.zone_to_slice:
            return "zone_unknown"
        if _parse_day(raw["date"]) is None:
            return "date_invalid"
        if not _is_int(raw["trip_count"]):
            return "trip_count_type"
        if raw["trip_count"] < 0:
            return "trip_count_negative"
        return None

    def _reject(
        self, kind: str, reason: str, record: str | None, detail: str | None
    ) -> None:
        if kind == "request":
            self.counters[
                "requests_invalid"
                if reason == "invalid_request"
                else "requests_conflict"
            ] += 1
        self.rejections.insert(
            0,
            {
                "kind": kind,
                "reason": reason,
                "event_id": record if kind == "event" else None,
                "request_id": record if kind == "request" else None,
                "detail": detail,
            },
        )

    # -- задания -------------------------------------------------------------
    def apply_request(self, raw: Any, batch_id: str | None = None) -> str:
        request_id = raw.get("request_id") if isinstance(raw, dict) else None
        valid = (
            isinstance(raw, dict)
            and set(raw) == set(REQUEST_FIELDS)
            and all(isinstance(raw[name], str) for name in REQUEST_FIELDS)
        )
        as_of = _parse_day(raw.get("as_of")) if valid else None
        if (
            not valid
            or as_of is None
            or as_of.weekday() != 0
            or raw["slice"] not in self.zones_of
        ):
            self._reject("request", "invalid_request", None, "schema")
            return "invalid_request"
        known = self.requests.get(request_id)
        if known is not None:
            if known["slice"] == raw["slice"] and known["as_of"] == as_of:
                return "replay"
            self._reject("request", "conflict", request_id, "request_id")
            return "conflict"
        if as_of != self.now:
            self._reject("request", "invalid_request", request_id, "as_of")
            return "invalid_request"
        self.requests[request_id] = {
            "slice": raw["slice"],
            "as_of": as_of,
            "version": self.version,
            "batch_id": batch_id,
        }
        return "accepted"

    def complete(self, request_id: str) -> None:
        """Сохранённый прогноз принятого задания (если есть активная версия)."""
        request = self.requests.get(request_id)
        if request is None or request_id in self.saved or request["version"] is None:
            return
        version = request["version"]
        weights = self.weights.get(version)
        value = (
            None
            if weights is None
            else bd.predict(weights, self.vector(request["slice"], request["as_of"]))
        )
        self.saved[request_id] = {
            "request_id": request_id,
            "slice": request["slice"],
            "target_week_start": _iso(request["as_of"]),
            "target_week_end": _iso(request["as_of"] + WEEK),
            "status": "ok",
            "value": value,
            "model_name": version[0],
            "model_version": version[1],
            "educational_now": _iso(request["as_of"]),
        }
        self.counters["forecasts_written"] += 1

    # -- курсовые признаки ---------------------------------------------------
    def vector(self, name: str, as_of: date) -> list[float]:
        def at(k: int) -> float:
            week = as_of - WEEK * k
            return (
                float(self.weekly.get((name, week), 0))
                if week >= OBSERVED_FROM
                else 0.0
            )

        values: dict[str, float] = {f"lag_{lag}": at(lag) for lag in (1, 2, 4, 8, 52)}
        for window in (4, 8, 52):
            values[f"ma_{window}"] = sum(at(j) for j in range(1, window + 1)) / window
        angle = 2 * math.pi * (as_of.isocalendar().week - 1) / 52
        values["week_sin"] = math.sin(angle)
        values["week_cos"] = math.cos(angle)
        values["trend"] = (as_of - OBSERVED_FROM).days / 364
        return [values[feature] for feature in bd.FEATURE_ORDER]

    # -- спрос и метки -------------------------------------------------------
    def demand(self, name: str, week: date) -> int:
        return self.weekly.get((name, week), 0)

    def matured(self, week: date) -> bool:
        return self.now >= week + WEEK and self.closed_until >= week + WEEK

    def facts(self, name: str, week: date) -> dict[str, Any]:
        demand = self.demand(name, week)
        matured = self.matured(week)
        return {
            "slice": name,
            "week": _iso(week),
            "demand": demand,
            "matured": matured,
            "label": demand if matured else None,
        }

    def labels_count(self) -> dict[str, int]:
        matured = sum(
            1
            for row in self.saved.values()
            if self.matured(date.fromisoformat(row["target_week_start"]))
        )
        return {"matured": matured, "immature": len(self.saved) - matured}

    def quality(self) -> dict[str, Any]:
        """§9/§15.9: по сохранённым ok-строкам с as_of ≥ eval_from и зрелой
        меткой; ``n`` считает все такие строки, MAE известен, только если
        известны все значения (собственная модель студента миру неизвестна)."""
        grouped: dict[tuple[str, str], list[float | None]] = {}
        for row in self.saved.values():
            key = (row["model_name"], row["model_version"])
            grouped.setdefault(key, [])
            week = date.fromisoformat(row["target_week_start"])
            if week < bd.EVAL_FROM or not self.matured(week):
                continue
            label = self.demand(row["slice"], week)
            grouped[key].append(None if row["value"] is None else abs(row["value"] - label))
        by_version: dict[str, Any] = {}
        for (name, version), errors in grouped.items():
            known = [e for e in errors if e is not None]
            mean = sum(known) / len(known) if len(known) == len(errors) and errors else None
            status = "not_assessed"
            if errors:
                if len(errors) < self.policy["min_matured"]:
                    status = "insufficient_data"
                elif mean is None:
                    status = None
                else:
                    status = "ok" if mean <= self.policy["quality_threshold"] else "degraded"
            by_version.setdefault(name, {})[version] = {
                "n": len(errors),
                "mae": mean,
                "rmse": math.sqrt(sum(e * e for e in known) / len(known)) if mean is not None else None,
                "status": status,
            }
        return {"by_version": by_version}

    def drift(self) -> dict[str, Any]:
        reference_from = REFERENCE_UNTIL - timedelta(days=90)
        reference_weeks = bd.full_weeks(
            max(reference_from, OBSERVED_FROM), REFERENCE_UNTIL
        )
        current_from = max(self.now - timedelta(days=90), OBSERVED_FROM)
        current_weeks = bd.full_weeks(current_from, self.now)

        def counts(weeks: list[date]) -> list[int]:
            out = [0] * 5
            for week in weeks:
                for name in self.names:
                    out[bin_index(self.demand(name, week))] += 1
            return out

        ref_counts, cur_counts = counts(reference_weeks), counts(current_weeks)
        n_ref, n_cur = (
            len(self.names) * len(reference_weeks),
            len(self.names) * len(current_weeks),
        )
        ref_bins, cur_bins = shares(ref_counts), shares(cur_counts)
        statistic = None if n_ref == 0 or n_cur == 0 else half_l1(ref_bins, cur_bins)
        frozen = self.closed_until >= REFERENCE_UNTIL
        window_end = current_weeks[-1] + WEEK if current_weeks else self.now
        closed = self.closed_until >= window_end
        if n_ref == 0 or n_cur == 0 or n_ref < 200 or n_cur < 200:
            status = "insufficient_data"
        elif frozen and closed and statistic is not None and statistic >= 0.20:
            status = "drift"
        else:
            status = "ok"
        return {
            "status": status,
            "statistic": statistic,
            "threshold": 0.20,
            "min_observations": 200,
            "reference": {
                "from": _iso(reference_from),
                "until": _iso(REFERENCE_UNTIL),
                "n": n_ref,
                "bins": ref_bins,
                "frozen": frozen,
            },
            "current": {"n": n_cur, "bins": cur_bins},
            "window_closed": closed,
            "alert": status == "drift",
        }

    # -- алерты --------------------------------------------------------------
    def open_alert(self, kind: str, condition: bool, severity: str) -> bool:
        if not condition or self.is_open(kind):
            return False
        self.alerts.insert(0, {"kind": kind, "severity": severity, "status": "open"})
        return True

    def is_open(self, kind: str) -> bool:
        return any(
            alert["kind"] == kind and alert["status"] == "open" for alert in self.alerts
        )

    def open_kinds(self) -> list[str]:
        return sorted(
            {alert["kind"] for alert in self.alerts if alert["status"] == "open"}
        )

    def ack(self, kind: str) -> None:
        for alert in self.alerts:
            if alert["kind"] == kind and alert["status"] == "open":
                alert["status"] = "acknowledged"

    def evaluate(self) -> None:
        """Оценка drift, event_conflict и quality по текущему состоянию (§12)."""
        drift = self.drift()
        self.open_alert("drift", drift["alert"], "critical")
        cursor = self.counters["conflicts"] + self.counters["requests_conflict"]
        self.open_alert("event_conflict", cursor > self.conflict_cursor, "warning")
        self.conflict_cursor = cursor
        quality = (
            self.quality()["by_version"].get(self.version[0], {})
            if self.version
            else {}
        )
        entry = quality.get(self.version[1]) if self.version else None
        self.open_alert(
            "quality",
            entry is not None
            and entry["n"] >= self.policy["min_matured"]
            and entry["mae"] is not None
            and entry["mae"] > self.policy["quality_threshold"],
            "warning",
        )

    def retrain_expected(self, *, time_changed: bool) -> bool:
        """§11: окно [now − 90, now) по as_of, зрелые, действующая версия."""
        if (
            not self.policy.get("retrain_enabled", True)
            or not time_changed
            or self.version is None
        ):
            return False
        start = self.now - timedelta(days=90)
        window = 0
        for row in self.saved.values():
            if (row["model_name"], row["model_version"]) != self.version or row[
                "value"
            ] is None:
                continue
            week = date.fromisoformat(row["target_week_start"])
            if week >= bd.EVAL_FROM and start <= week < self.now and self.matured(week):
                window += 1
        if window < self.policy["min_matured"]:
            return False
        entry = (
            self.quality()["by_version"].get(self.version[0], {}).get(self.version[1])
        )
        return (
            entry is not None
            and entry["mae"] is not None
            and entry["mae"] > self.policy["quality_threshold"]
        )

    # -- выпуск --------------------------------------------------------------
    def activate(self, version: tuple[str, str]) -> None:
        if self.version is not None and self.version != version:
            self.previous = self.version
        self.version = version

    def window_matured(self) -> int:
        start = self.now - timedelta(days=90)
        return sum(
            1
            for row in self.saved.values()
            if self.version is not None
            and (row["model_name"], row["model_version"]) == self.version
            and start <= date.fromisoformat(row["target_week_start"]) < self.now
            and self.matured(date.fromisoformat(row["target_week_start"]))
        )


# ---------------------------------------------------------------------------
# Сценарий: шаги и ожидания
# ---------------------------------------------------------------------------


class Scenario:
    def __init__(
        self,
        name: str,
        klass: str,
        description: str,
        question: str,
        world: World,
        input_dates: dict[str, str],
    ) -> None:
        self.name = name
        self.klass = klass
        self.description = description
        self.question = question
        self.world = world
        self.input = input_dates
        self.steps: list[dict[str, Any]] = []
        self.expected: dict[str, Any] = {}

    def step(self, op: str, **fields: Any) -> int:
        self.steps.append({"op": op, **fields})
        return len(self.steps) - 1

    def note(self, text: str) -> None:
        self.step("note", text=text)

    def expect(self, index: int, **values: Any) -> None:
        self.expected[str(index)] = values

    # -- операции ------------------------------------------------------------
    def reset(self) -> None:
        self.step("reset")
        self.world.reset()

    def install_candidates(self) -> None:
        self.step(
            "install_candidates",
            source="data/candidates/*",
            target="models/<model_name>/<version>/",
        )

    def train_initial(self, activation_id: str) -> None:
        self.step("train_initial", activation_id=activation_id)
        self.world.activate(STUDENT_MODEL)  # начальная модель студента (значения миру неизвестны)

    def activate(
        self,
        model_name: str,
        model_version: str,
        activation_id: str,
        evaluation_id: str | None = None,
        initial: bool | None = None,
        expect_status: int = 200,
        expect_code: str | None = None,
    ) -> None:
        body: dict[str, Any] = {
            "model_name": model_name,
            "model_version": model_version,
            "activation_id": activation_id,
        }
        if evaluation_id is not None:
            body["evaluation_id"] = evaluation_id
        if initial:
            body["initial"] = True
        index = self.step("activate", body=body, status=expect_status, code=expect_code)
        self.expect(index, status=expect_status, code=expect_code)
        if expect_status == 200:
            self.world.activate((model_name, model_version))

    def time(self, now: str, closed_until: str) -> int:
        index = self.step("time", now=now, closed_until=closed_until)
        changed = self.world.set_time(date.fromisoformat(now), date.fromisoformat(closed_until))
        version = self.world.version
        run = None  # своя модель студента: триггер оценивается сценарием
        if version is None:
            run = False  # без активной версии переобучению не из чего запускаться
        elif version in self.world.weights:
            run = self.world.retrain_expected(time_changed=changed)
        self.expect(
            index,
            status=200,
            changed=changed,
            retrain="см. expect_retrain" if run is None else ({"run_id": "строка", "trigger": "auto"} if run else None),
        )
        return index

    def time_reject(self, now: str, closed_until: str, why: str) -> None:
        index = self.step("time_reject", now=now, closed_until=closed_until, why=why)
        valid = self.world.time_valid(
            date.fromisoformat(now), date.fromisoformat(closed_until)
        )
        assert not valid, why
        self.expect(
            index,
            status=400,
            code="invalid_request",
            now_unchanged=_iso(self.world.now),
            closed_until_unchanged=_iso(self.world.closed_until),
        )

    def event(
        self,
        event_id: str,
        zone_id: Any,
        day: str | date,
        trip_count: Any,
        outcome: str | None = None,
    ) -> None:
        payload = {
            "event_id": event_id,
            "zone_id": zone_id,
            "date": _iso(day) if isinstance(day, date) else day,
            "trip_count": trip_count,
        }
        index = self.step("event", payload=payload, outcome=outcome)
        actual = self.world.apply_event(payload)
        if outcome is not None:
            assert actual == outcome, (event_id, actual, outcome)
        self.expect(index, outcome=actual)

    def event_raw(self, payload: Any, outcome: str) -> None:
        index = self.step("event", payload=payload, outcome=outcome)
        actual = self.world.apply_event(payload)
        assert actual == outcome, (payload, actual, outcome)
        self.expect(index, outcome=actual)

    def request(
        self,
        request_id: str,
        slice_name: str,
        as_of: str | date,
        via: str = "http",
        outcome: str | None = None,
        http_status: int | None = 202,
    ) -> None:
        payload = {
            "request_id": request_id,
            "slice": slice_name,
            "as_of": _iso(as_of) if isinstance(as_of, date) else as_of,
        }
        index = self.step("request", payload=payload, via=via)
        actual = self.world.apply_request(payload)
        if outcome is not None:
            assert actual == outcome, (request_id, actual, outcome)
        if http_status is not None:
            self.expect(
                index,
                http=http_status,
                queued={"request_id": request_id, "status": "queued"},
            )
        self.expect(index, handler_outcome=actual)

    def request_raw(self, payload: Any, outcome: str) -> None:
        index = self.step("request", payload=payload, via="stream")
        actual = self.world.apply_request(payload)
        assert actual == outcome, (payload, actual, outcome)
        self.expect(index, handler_outcome=actual)

    def batch(
        self, batch_id: str, items: list[tuple[str, str, str]], statuses: list[str]
    ) -> None:
        compact = len(items) == len(self.world.names) and items[0][0].rsplit("-", 1)[0] == items[-1][0].rsplit("-", 1)[0]
        if compact:
            # 43 задания по срезам: в файле — компактно, разворачивается в slices.json
            payload = {
                "count": len(items),
                "request_ids": items[0][0].rsplit("-", 1)[0] + "-<i>, i = 0…42",
                "as_of": items[0][2],
                "slices": "все 43 среза в порядке slices.json",
            }
        else:
            payload = {"items": [{"request_id": r, "slice": s, "as_of": a} for r, s, a in items]}
        index = self.step("batch", batch_id=batch_id, payload=payload)
        for r, s, a in items:
            self.world.apply_request(
                {"request_id": r, "slice": s, "as_of": a}, batch_id=batch_id
            )
        self.expect(
            index,
            http=202,
            results=f"{len(items)} × queued, в порядке запроса"
            if compact
            else [
                {"request_id": r, "status": st}
                for (r, _s, _a), st in zip(items, statuses, strict=True)
            ],
        )

    def feed(self, source: str, **fields: Any) -> None:
        self.step("feed", source=source, **fields)

    def wait_boundary(self, complete: Sequence[str] | None = None) -> None:
        """Граница обработки (§7); ``complete`` — задания, которые к этому моменту
        получают сохранённый прогноз (активная версия известна миру)."""
        self.step("wait_boundary")
        for request_id in complete or []:
            self.world.complete(request_id)

    def craft_week(self, prefix: str, week: str, error: int) -> None:
        """Факты недели из сохранённых прогнозов (``tools/week_events.py``):
        demand среза = round(value) + error, одно событие на первый.zone среза,
        день = week + 3. Для курсных кандидатов события попадают в мир."""
        index = self.step("craft_week", prefix=prefix, week=week, error=error, day_offset=3)
        as_of = date.fromisoformat(week)
        known = True
        for i, name in enumerate(self.world.names):
            row = self.world.saved.get(f"{prefix}-{i}")
            assert row is not None, (prefix, i)
            if row["value"] is None:
                known = False
                continue
            count = max(0, round(row["value"]) + error)
            self.world.apply_event(
                {
                    "event_id": f"e-{prefix}-{i}",
                    "zone_id": self.world.zones_of[name][0],
                    "date": _iso(as_of + timedelta(days=3)),
                    "trip_count": count,
                }
            )
        self.expect(index, tool="data/tools/week_events.py", events=len(self.world.names), demand=f"round(value) + {error}")

    def batch_all(self, batch_id: str, prefix: str, as_of: str, complete: bool = True) -> None:
        """Пакет из 43 заданий (по срезу) на неделю ``as_of``; ``complete`` —
        к границе все они получают сохранённый прогноз."""
        items = [(f"{prefix}-{i}", name, as_of) for i, name in enumerate(self.world.names)]
        self.batch(batch_id, items, ["queued"] * len(items))
        self.wait_boundary(complete=[r for r, _n, _a in items] if complete else [])

    def expect_values(self, prefix: str, count: int, version: tuple[str, str] | None = None) -> None:
        """Значения 43 сохранённых прогнозов ``<prefix>-<i>`` (курсный кандидат)."""
        values = {f"{prefix}-{i}": self.world.saved[f"{prefix}-{i}"]["value"] for i in range(count)}
        assert all(v is not None for v in values.values()), prefix
        if version is not None:
            for i in range(count):
                row = self.world.saved[f"{prefix}-{i}"]
                assert (row["model_name"], row["model_version"]) == version
        index = self.step("expect_forecasts", prefix=prefix, count=count, tolerance=1e-9, values=values)
        self.expect(index, values=values, tolerance=1e-9)

    # -- ожидания ------------------------------------------------------------
    def expect_status(self, **expected: Any) -> None:
        """Ожидаемые счётчики ``GET /stream/status`` (сверяются с миром)."""
        for name, value in expected.items():
            if name.endswith("_pending"):
                continue  # pending считаем по сценарию (мир не моделирует ожидание)
            assert self.world.counters[name] == value, (name, value, self.world.counters[name])
        index = self.step("expect_status", **expected)
        self.expect(index, **expected)

    def expect_facts(self, slice_name: str, week: str | date, **expected: Any) -> None:
        """``GET /facts?slice=&week=``: ожидание сверяется с миром."""
        week_date = week if isinstance(week, date) else date.fromisoformat(week)
        facts = self.world.facts(slice_name, week_date)
        for name, value in expected.items():
            assert facts[name] == value, (slice_name, week, name, value, facts[name])
        index = self.step("expect_facts", **facts)
        self.expect(index, **facts)

    def expect_forecast(
        self, request_id: str, pending: bool = False, unchanged_from: str | None = None
    ) -> None:
        row = self.world.saved.get(request_id)
        if pending:
            assert row is None, request_id
            index = self.step(
                "expect_forecast", request_id=request_id, status="pending"
            )
            self.expect(index, status="pending", http=200)
            return
        assert row is not None, request_id
        fields = {k: v for k, v in row.items() if k != "created_at" and v is not None}
        index = self.step("expect_forecast", **fields)
        self.expect(index, **fields, http=200)

    def expect_report(self, *paths: str, label: str | None = None) -> None:
        # Каждый GET /monitor/report оценивает drift, event_conflict и quality (§12).
        self.world.evaluate()
        report = self.report()
        index = self.step(
            "expect_report", label=label or ", ".join(paths), fields=list(paths)
        )
        values = {path: _path(report, path) for path in paths}
        self.steps[index]["values"] = values
        self.expect(
            index, **{f"report.{path}": value for path, value in values.items()}
        )

    def expect_alerts(self, open_kinds: list[str] | None = None, **kinds: Any) -> None:
        """Открытые виды алертов; без аргумента — как в мире (мир знает правила
        drift/quality/input_quality/event_conflict), с аргументом — явное
        ожидание (stream_lag и случаи с неизвестными значениями модели)."""
        expected = sorted(open_kinds) if open_kinds is not None else self.world.open_kinds()
        index = self.step("expect_alerts", open=expected)
        self.expect(index, open=expected, severities={k: ("critical" if k == "drift" else "warning") for k in expected})

    def expect_model(self, **fields: Any) -> None:
        index = self.step("expect_model", **fields)
        self.expect(index, **fields)

    def expect_rejections(self, index: int, **fields: Any) -> None:
        step = self.step("expect_rejections", index=index, **fields)
        self.expect(step, **fields)

    def expect_retrain(self, **fields: Any) -> None:
        index = self.step("expect_retrain", **fields)
        self.expect(index, **fields)

    def expect_http(
        self,
        method: str,
        path: str,
        status: int,
        code: str | None = None,
        body: Any = None,
    ) -> None:
        index = self.step(
            "expect_http", method=method, path=path, body=body, status=status, code=code
        )
        self.expect(index, status=status, code=code)

    def report(self) -> dict[str, Any]:
        world = self.world
        report: dict[str, Any] = {
            "now": _iso(world.now),
            "closed_until": _iso(world.closed_until),
            "input_quality": {
                name: world.counters[name] for name in STATUS_COUNTERS[:6]
            }
            | {"since_last_advance": dict(world.since)},
            "drift": world.drift(),
            "forecasts": {"total": len(world.saved), "by_version": {}},
            "stream_health": {
                "events_pending": 0,
                "requests_pending": 0,
                "oldest_pending_idle_seconds": 0,
            },
            "labels": world.labels_count(),
            "quality": world.quality(),
        }
        grouped: dict[tuple[str, str], list[float]] = {}
        for row in world.saved.values():
            if row["value"] is not None:
                grouped.setdefault(
                    (row["model_name"], row["model_version"]), []
                ).append(row["value"])
        for (name, version), values in grouped.items():
            report["forecasts"]["by_version"].setdefault(name, {})[version] = {
                "count": len(values),
                "mean_value": sum(values) / len(values),
                "histogram": histogram(values),
            }
        return report

    def document(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "class": self.klass,
            "description": self.description,
            "question": self.question,
            "input": self.input,
            "steps": self.steps,
        }


def _path(document: dict[str, Any], path: str) -> Any:
    current: Any = document
    for part in path.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current
