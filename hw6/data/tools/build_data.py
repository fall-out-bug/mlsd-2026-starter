#!/usr/bin/env python3
"""Генератор курсовых данных HW6 (``hw6/data/``). Только stdlib, детерминированно.

    python3 hw6/data/tools/build_data.py --weekly-slices <путь>/weekly_slices.csv \
        [--slices <путь>/slices.json] [--hgb-band hw6/data/tools/hgb_band.json] [--check]

Источники — два открытых файла курса (NYC TLC, public domain), генератор
отказывается работать с любыми другими байтами (закреплённые sha256):

- ``weekly_slices.csv`` — недельная таблица аудита (157 понедельников
  2014-12-29 … 2017-12-25 × 43 среза; в стартер попадают только недели до
  2017-01-01 — проверочный период не поставляется);
- ``slices.json`` — курсовая нарезка (43 среза, 265 зон), копируется байт-в-байт
  в ``data/slices.json``.

Что собирается (всё — в ``hw6/data/``):

- ``slices.json``                      копия нарезки;
- ``history/events.jsonl.gz``          открытая история 2015-01-05 … 2016-12-31
                                       (192 655 суточных событий, подаётся в поток);
- ``train/events.jsonl.gz``            обучающий корпус: та же история без шести
                                       недель validation (181 525 событий) — как
                                       ``HW6_INPUT_DIR/train/events.jsonl`` на сервере;
- ``validation.json``                  локальный набор допуска: 43 среза × 6 недель
                                       2016-09-26 … 2016-10-31, ``fact`` = реальный
                                       спрос + сдвиг 750 (на сервере сдвиг другой);
- ``candidates/``                      три курсных линейных кандидата (фикстура,
                                       подходящий, неподходящий), ridge λ=25;
- ``proxy/``                           открытый прокси: 52 недели 2017 = недели
                                       2015 × 0.79, события прокси, полоса опорных
                                       моделей (``band.json``);
- ``request.json``                     локальный вход (календарь и политика);
- ``scenarios/`` и ``expected.json``   открытые сценарии и независимые ожидания
                                       (собирает ``scenarios.py``);
- ``README.md``, ``sha256sums.txt``    провенанс и контрольные суммы.

Схема суточных событий (§6 контракта): недельная клетка среза раскладывается
по дням фиксированным профилем дня недели (базисные пункты, пн … вс:
1420, 1430, 1430, 1440, 1520, 1450, 1310; largest-remainder, точно до поездки)
и по зонам среза равными долями (остаток — по одной поездке первым зонам в
порядке ``slices.json``). Сумма событий по (срез, неделя) поэтому ровно равна
клетке таблицы — генератор проверяет это на каждой покрытой неделе.

Полоса опорных моделей (``proxy/band.json``): все модели, кроме hgb, считаются
здесь (stdlib). Записи ``hgb*`` берутся из ``--hgb-band`` (файл собирает
``band_hgb.py`` с scikit-learn; без файла записи hgb в полосу не попадают).
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import random
import sys
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

DATA = Path(__file__).resolve().parents[1]
TOOLS = DATA / "tools"

WEEKLY_SLICES_SHA256 = (
    "a7543ce9cfef3446f3ffdbf7c7cb1159692ea44ed58a4ca0d76ae076fc3b39cd"
)
COURSE_SLICES_SHA256 = (
    "2f7c309c51a446a5957ec7ad53b73e3f5efd5f172473c72b4525e489bf3d1482"
)

CONTRACT = "hw6-forecast-v1"
OBSERVED_FROM = date(2015, 1, 5)
OBSERVED_UNTIL = date(2018, 1, 1)
TRAIN_FROM = OBSERVED_FROM
EVAL_FROM = OBSERVED_FROM
REFERENCE_UNTIL = date(2016, 9, 1)
OPEN_END = date(2017, 1, 1)  # события с date < OPEN_END — открытая история
POLICY: dict[str, Any] = {
    "min_matured": 200,
    "quality_threshold": 4000,
    "delta": 300,  # локальная delta ≠ серверной (200): решения локального прогона не переносимы
    "rollback_failures": 3,
    "retrain_enabled": True,
}

DAY_PROFILE_BP = (1420, 1430, 1430, 1440, 1520, 1450, 1310)
VALIDATION_FROM = date(2016, 9, 26)
VALIDATION_WEEKS = 6
VALIDATION_SHIFT = 750  # локальный сдвиг фактов ≠ серверному (+500)

FEATURE_ORDER = (
    "lag_1",
    "lag_2",
    "lag_4",
    "lag_8",
    "lag_52",
    "ma_4",
    "ma_8",
    "ma_52",
    "week_sin",
    "week_cos",
    "trend",
)
HISTORY_FEATURES = (
    "lag_1",
    "lag_2",
    "lag_4",
    "lag_8",
    "lag_52",
    "ma_4",
    "ma_8",
    "ma_52",
)
RIDGE_LAMBDA = 25.0  # λ локальных кандидатов (серверная сборка использует другую)
CANDIDATES: tuple[dict[str, Any], ...] = (
    {
        "role": "fixture",
        "model_name": "course-fixture",
        "model_version": "1",
        "active": HISTORY_FEATURES,
        "rule": "все восемь признаков истории; строки — 43 среза × 38 недель 2016-01-04 … 2016-09-19",
        "window": (date(2016, 1, 4), date(2016, 9, 19)),
    },
    {
        "role": "suitable",
        "model_name": "course-candidate",
        "model_version": "2",
        "active": ("lag_1", "lag_52"),
        "rule": "argmin скользящего backtest по подмножествам признаков истории (источники с 2016-03-28), те же строки",
        "window": (date(2016, 1, 4), date(2016, 9, 19)),
    },
    {
        "role": "unsuitable",
        "model_name": "course-candidate",
        "model_version": "3",
        "active": HISTORY_FEATURES,
        "rule": "все восемь признаков истории, но строки — только 43 среза × 45 недель 2015-02-23 … 2015-12-28: прошлогодний режим, лаг 52 везде 0, тренд не экстраполируется",
        "window": (date(2015, 2, 23), date(2015, 12, 28)),
    },
)
ADMIT_MARGIN = 1.5 * POLICY["delta"]
REJECT_MARGIN = 2.0 * POLICY["delta"]

PROXY_MULTIPLIER = 0.79
PROXY_TARGET_FIRST = date(2017, 1, 2)
PROXY_SOURCE_FIRST = date(2015, 1, 5)
PROXY_WEEKS = 52


# ---------------------------------------------------------------------------
# Источники
# ---------------------------------------------------------------------------


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pinned(path: Path, expected: str) -> bytes:
    data = path.read_bytes()
    actual = sha256_bytes(data)
    if actual != expected:
        raise SystemExit(
            f"{path}: sha256 {actual} не совпадает с закреплённым {expected}"
        )
    return data


def load_weekly_table(
    path: Path,
) -> tuple[list[str], list[date], dict[tuple[str, date], int]]:
    rows = list(
        csv.reader(io.StringIO(_pinned(path, WEEKLY_SLICES_SHA256).decode("utf-8")))
    )
    header, body = rows[0], rows[1:]
    if header[0] != "week":
        raise SystemExit("weekly_slices.csv: первый столбец должен быть 'week'")
    names = header[1:]
    weeks: list[date] = []
    table: dict[tuple[str, date], int] = {}
    for row in body:
        week = date.fromisoformat(row[0])
        if week.weekday() != 0 or len(row) != len(names) + 1:
            raise SystemExit(f"weekly_slices.csv: неверная строка {row[0]}")
        weeks.append(week)
        for name, cell in zip(names, row[1:], strict=True):
            trips = int(cell)
            if trips < 0:
                raise SystemExit(
                    f"weekly_slices.csv: отрицательная клетка {name} {week}"
                )
            table[(name, week)] = trips
    if weeks != sorted(set(weeks)):
        raise SystemExit("weekly_slices.csv: недели должны быть уникальны и возрастать")
    return names, weeks, table


def load_course_slices(path: Path | None = None) -> tuple[dict[str, Any], bytes]:
    """Курсовая нарезка: ``--slices`` (если задан), иначе уже лежащая ``data/slices.json``."""
    for candidate in (path, DATA / "slices.json", TOOLS / "slices.json"):
        if candidate is not None and candidate.is_file():
            data = _pinned(candidate, COURSE_SLICES_SHA256)
            return json.loads(data), data
    raise SystemExit(
        "нет курсовой нарезки: передайте --slices <путь>/slices.json (sha256 "
        + COURSE_SLICES_SHA256
        + ")"
    )


# ---------------------------------------------------------------------------
# Календарь
# ---------------------------------------------------------------------------

WEEK = timedelta(days=7)


def week_start(day: date) -> date:
    return day - timedelta(days=day.weekday())


def full_weeks(start: date, end: date) -> list[date]:
    first = week_start(start)
    if first < start:
        first += WEEK
    weeks = []
    current = first
    while current + WEEK <= end:
        weeks.append(current)
        current += WEEK
    return weeks


def mondays(year: int) -> list[date]:
    return full_weeks(date(year, 1, 1), date(year + 1, 1, 1))


def validation_weeks() -> list[date]:
    return [VALIDATION_FROM + WEEK * index for index in range(VALIDATION_WEEKS)]


# ---------------------------------------------------------------------------
# События: клетка → дни × зоны
# ---------------------------------------------------------------------------


def split_integer(total: int, weights: Sequence[int]) -> list[int]:
    """Largest-remainder: части ``total·w // 10 000``, остаток — по одному
    наибольшим остаткам, при равенстве — меньшему индексу."""
    if sum(weights) != 10_000:
        raise ValueError("сумма весов должна быть 10 000 базисных пунктов")
    numerators = [total * weight for weight in weights]
    parts = [numerator // 10_000 for numerator in numerators]
    missing = total - sum(parts)
    order = sorted(range(len(weights)), key=lambda i: (-(numerators[i] % 10_000), i))
    for index in order[:missing]:
        parts[index] += 1
    return parts


def split_over_zones(day_total: int, zone_count: int) -> list[int]:
    base, extra = divmod(day_total, zone_count)
    return [base + (1 if index < extra else 0) for index in range(zone_count)]


def cell_events(
    cell: int, zones: Sequence[int], week: date
) -> list[tuple[date, int, int]]:
    """``(date, zone_id, trip_count)`` одной клетки ``(срез, неделя)``."""
    out: list[tuple[date, int, int]] = []
    for offset, day_total in enumerate(split_integer(cell, DAY_PROFILE_BP)):
        day = week + timedelta(days=offset)
        for zone, count in zip(
            zones, split_over_zones(day_total, len(zones)), strict=True
        ):
            out.append((day, zone, count))
    return out


def events_of_table(
    names: Sequence[str],
    weeks: Sequence[date],
    table: dict[tuple[str, date], int],
    slices: dict[str, Any],
    *,
    id_prefix: str = "e-",
    skip_weeks: Sequence[date] = (),
    until: date | None = None,
) -> list[dict[str, Any]]:
    """Суточные события §6 для всех недель ``weeks`` (в порядке ``(date, zone_id)``),
    ``event_id`` — последовательный ``<prefix><seq:07d>``. Недели ``skip_weeks``
    не попадают в файл; ``until`` (исключительная граница) отрезает события
    поздних дат. Нумерацию они не меняют (как на сервере: id общие для всей
    открытой истории)."""
    zones_of = {name: list(slices["slices"][name]) for name in names}
    rows: list[tuple[date, int, int]] = []
    for week in weeks:
        if week in skip_weeks:
            continue
        for name in names:
            rows.extend(cell_events(table[(name, week)], zones_of[name], week))
    if until is not None:
        rows = [row for row in rows if row[0] < until]
    rows.sort(key=lambda row: (row[0], row[1]))
    return [
        {
            "event_id": f"{id_prefix}{seq:07d}",
            "zone_id": zone,
            "date": day.isoformat(),
            "trip_count": count,
        }
        for seq, (day, zone, count) in enumerate(rows)
    ]


def events_bytes(events: Sequence[dict[str, Any]]) -> bytes:
    template = '{{"event_id":"{event_id}","zone_id":{zone_id},"date":"{date}","trip_count":{trip_count}}}\n'
    return "".join(template.format(**event) for event in events).encode("utf-8")


def gzip_bytes(data: bytes) -> bytes:
    raw = io.BytesIO()
    with gzip.GzipFile(
        filename="", mode="wb", compresslevel=9, mtime=0, fileobj=raw
    ) as gz:
        gz.write(data)
    return raw.getvalue()


def weekly_sums(
    events: Sequence[dict[str, Any]], zone_to_slice: dict[int, str]
) -> dict[tuple[str, date], int]:
    sums: dict[tuple[str, date], int] = {}
    for event in events:
        key = (
            zone_to_slice[event["zone_id"]],
            week_start(date.fromisoformat(event["date"])),
        )
        sums[key] = sums.get(key, 0) + event["trip_count"]
    return sums


# ---------------------------------------------------------------------------
# Курсовая схема признаков
# ---------------------------------------------------------------------------


class Features:
    """Курсовые признаки пары ``(срез, as_of)``: ``D(w)`` — недельный спрос
    среза; недели раньше ``observed_from`` и недели без событий дают 0."""

    def __init__(
        self, names: Sequence[str], demand: dict[tuple[str, date], int]
    ) -> None:
        self.names = list(names)
        self._demand = demand

    def d(self, name: str, week: date) -> int:
        if week < OBSERVED_FROM:
            return 0
        return self._demand.get((name, week), 0)

    def weeks(self) -> list[date]:
        """Недели, для которых известен спрос (возрастающие)."""
        return sorted({week for _name, week in self._demand})

    def vector(self, name: str, as_of: date) -> list[float]:
        at = lambda k: float(self.d(name, as_of - WEEK * k))  # noqa: E731
        values: dict[str, float] = {}
        for lag in (1, 2, 4, 8, 52):
            values[f"lag_{lag}"] = at(lag)
        for window in (4, 8, 52):
            values[f"ma_{window}"] = sum(at(j) for j in range(1, window + 1)) / window
        angle = 2 * math.pi * (as_of.isocalendar().week - 1) / 52
        values["week_sin"] = math.sin(angle)
        values["week_cos"] = math.cos(angle)
        values["trend"] = (as_of - OBSERVED_FROM).days / 364
        return [values[feature] for feature in FEATURE_ORDER]


# ---------------------------------------------------------------------------
# Ridge без свободного члена (stdlib, Холецкий)
# ---------------------------------------------------------------------------


def cholesky_solve(
    matrix: Sequence[Sequence[float]], vector: Sequence[float]
) -> list[float]:
    n = len(vector)
    lower = [[0.0] * n for _ in range(n)]
    for i in range(n):
        for j in range(i + 1):
            total = matrix[i][j] - sum(lower[i][k] * lower[j][k] for k in range(j))
            if i == j:
                if total <= 0.0:
                    raise ValueError("матрица не положительно определена")
                lower[i][i] = math.sqrt(total)
            else:
                lower[i][j] = total / lower[j][j]
    y = [0.0] * n
    for i in range(n):
        y[i] = (vector[i] - sum(lower[i][k] * y[k] for k in range(i))) / lower[i][i]
    x = [0.0] * n
    for i in reversed(range(n)):
        x[i] = (y[i] - sum(lower[k][i] * x[k] for k in range(i + 1, n))) / lower[i][i]
    return x


def ridge_fit(
    rows: Sequence[Sequence[float]],
    targets: Sequence[float],
    active: Sequence[str],
    lam: float,
) -> list[float]:
    """Ridge без свободного члена по активным столбцам (RMS-масштабирование);
    неактивные коэффициенты — ровно ``0.0``."""
    columns = [FEATURE_ORDER.index(name) for name in active]
    count = len(rows)
    scale = []
    for column in columns:
        mean_square = sum(row[column] * row[column] for row in rows) / count
        scale.append(math.sqrt(mean_square) if mean_square > 0.0 else 1.0)
    width = len(columns)
    gram = [[0.0] * width for _ in range(width)]
    moment = [0.0] * width
    for row, y in zip(rows, targets, strict=True):
        x = [row[column] / s for column, s in zip(columns, scale, strict=True)]
        for i in range(width):
            moment[i] += x[i] * y
            for j in range(i, width):
                gram[i][j] += x[i] * x[j]
    for i in range(width):
        for j in range(i):
            gram[i][j] = gram[j][i]
    matrix = [
        [gram[i][j] + (lam if i == j else 0.0) for j in range(width)]
        for i in range(width)
    ]
    solved = cholesky_solve(matrix, moment)
    coefficients = [0.0] * len(FEATURE_ORDER)
    for column, s, value in zip(columns, scale, solved, strict=True):
        coefficients[column] = value / s
    return coefficients


def raw_prediction(weights: dict[str, float], vector: Sequence[float]) -> float:
    return weights["bias"] + sum(
        c * x for c, x in zip(weights["coefficients"], vector, strict=True)
    )


def predict(weights: dict[str, float], vector: Sequence[float]) -> float:
    """Семантика артефакта курсного кандидата: ``max(0, bias + Σ coefᵢ·xᵢ)``."""
    return max(0.0, raw_prediction(weights, vector))


def mae(
    weights: dict[str, float],
    vectors: Sequence[Sequence[float]],
    facts: Sequence[float],
) -> float:
    return sum(
        abs(predict(weights, x) - fact) for x, fact in zip(vectors, facts, strict=True)
    ) / len(vectors)


def rmse(
    weights: dict[str, float],
    vectors: Sequence[Sequence[float]],
    facts: Sequence[float],
) -> float:
    return math.sqrt(
        sum(
            (predict(weights, x) - fact) ** 2
            for x, fact in zip(vectors, facts, strict=True)
        )
        / len(vectors)
    )


def training_rows(
    features: Features, window: tuple[date, date], names: Sequence[str]
) -> tuple[list[list[float]], list[float], list[date]]:
    """``(rows, targets, target weeks)``: срез × неделя окна; цель — реальный
    (без сдвига) спрос недели."""
    excluded = set(validation_weeks())
    target_weeks = [
        week
        for week in features.weeks()
        if window[0] <= week <= window[1] and week not in excluded
    ]
    rows: list[list[float]] = []
    targets: list[float] = []
    for week in target_weeks:
        for name in names:
            rows.append(features.vector(name, week))
            targets.append(float(features.d(name, week)))
    return rows, targets, target_weeks


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def build_validation(features: Features) -> dict[str, Any]:
    """``validation.json``: 43 × 6 записей; ``fact`` = реальный спрос + сдвиг."""
    records = []
    for as_of in validation_weeks():
        for name in features.names:
            records.append(
                {
                    "slice": name,
                    "as_of": as_of.isoformat(),
                    "features": features.vector(name, as_of),
                    "fact": features.d(name, as_of) + VALIDATION_SHIFT,
                }
            )
    return {"schema": {"feature_order": list(FEATURE_ORDER)}, "records": records}


def validation_pairs(
    validation: dict[str, Any],
) -> tuple[list[list[float]], list[float]]:
    vectors = [record["features"] for record in validation["records"]]
    facts = [float(record["fact"]) for record in validation["records"]]
    return vectors, facts


# ---------------------------------------------------------------------------
# Кандидаты
# ---------------------------------------------------------------------------


def _json(document: Any) -> bytes:
    return (
        json.dumps(document, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    ).encode("utf-8")


def _file_facts(data: bytes) -> dict[str, Any]:
    return {"sha256": sha256_bytes(data), "bytes": len(data)}


def fit_candidates(features: Features) -> dict[str, dict[str, float]]:
    fitted: dict[str, dict[str, float]] = {}
    for spec in CANDIDATES:
        rows, targets, weeks_ = training_rows(features, spec["window"], features.names)
        if not rows:
            raise SystemExit(f"кандидат {spec['role']}: пустое окно обучения")
        coefficients = ridge_fit(rows, targets, spec["active"], RIDGE_LAMBDA)
        fitted[spec["role"]] = {"bias": 0.0, "coefficients": coefficients}
    return fitted


def check_candidates(
    features: Features, fitted: dict[str, dict[str, float]], validation: dict[str, Any]
) -> dict[str, float]:
    """Гарантии курса при сборке: роли выполняются с запасом; сырые прогнозы
    положительны на всех реальных векторах 2015–2016 и validation."""
    vectors, facts = validation_pairs(validation)
    real = [
        features.vector(name, week)
        for week in features.weeks()
        for name in features.names
    ]
    report: dict[str, float] = {}
    for spec in CANDIDATES:
        weights = fitted[spec["role"]]
        worst = min(raw_prediction(weights, vector) for vector in real + vectors)
        if worst < 0.0:
            raise SystemExit(
                f"{spec['role']}: сырой прогноз {worst:.1f} отрицателен на реальном векторе"
            )
        report[spec["role"]] = mae(weights, vectors, facts)
    if not report["suitable"] <= report["fixture"] - ADMIT_MARGIN:
        raise SystemExit(f"suitable не проходит с запасом 1.5·delta: {report}")
    if not report["unsuitable"] >= report["fixture"] + REJECT_MARGIN:
        raise SystemExit(f"unsuitable не отклоняется с запасом 2·delta: {report}")
    return report


def build_candidates(
    fitted: dict[str, dict[str, float]], features: Features
) -> dict[str, bytes]:
    """``candidates/``: манифест ролей и три файла каждой версии
    (``weights.json`` — артефакт)."""
    members: dict[str, bytes] = {}
    rows: list[dict[str, Any]] = []
    for spec in CANDIDATES:
        _rows, _targets, weeks_ = training_rows(
            features, spec["window"], features.names
        )
        weights = fitted[spec["role"]]
        schema_bytes = _json({"feature_order": list(FEATURE_ORDER)})
        weights_bytes = _json(weights)
        files = {
            "weights.json": _file_facts(weights_bytes),
            "schema.json": _file_facts(schema_bytes),
        }
        folder = f"candidates/{spec['model_name']}/{spec['model_version']}"
        members[f"{folder}/schema.json"] = schema_bytes
        members[f"{folder}/weights.json"] = weights_bytes
        members[f"{folder}/manifest.json"] = _json(
            {
                "model_name": spec["model_name"],
                "model_version": spec["model_version"],
                "fit": {
                    "method": "ridge-without-intercept",
                    "rule": spec["rule"],
                    "lambda": RIDGE_LAMBDA,
                    "active_features": list(spec["active"]),
                    "target_weeks": {
                        "from": weeks_[0].isoformat(),
                        "until": weeks_[-1].isoformat(),
                        "count": len(weeks_),
                    },
                    "rows": len(_rows),
                },
                "files": files,
            }
        )
        rows.append(
            {
                "role": spec["role"],
                "model_name": spec["model_name"],
                "model_version": spec["model_version"],
                "files": files,
            }
        )
    members["candidates/manifest.json"] = _json(
        {
            "schema": "hw6-course-candidates-v1",
            "model": {"type": "linear", "artifact": "weights.json", "output_min": 0.0},
            "feature_order": list(FEATURE_ORDER),
            "candidates": rows,
        }
    )
    return members


# ---------------------------------------------------------------------------
# Прокси: 52 недели 2017 = недели 2015 × 0.79
# ---------------------------------------------------------------------------


def proxy_weeks() -> list[date]:
    return [PROXY_TARGET_FIRST + WEEK * index for index in range(PROXY_WEEKS)]


def proxy_sources() -> list[date]:
    return [PROXY_SOURCE_FIRST + WEEK * index for index in range(PROXY_WEEKS)]


def proxy_round(value: float) -> int:
    """Округление до ближайшего целого, половина — вверх."""
    return int(math.floor(value + 0.5))


def proxy_facts(
    names: Sequence[str], table: dict[tuple[str, date], int]
) -> dict[tuple[str, date], int]:
    facts: dict[tuple[str, date], int] = {}
    for target, source in zip(proxy_weeks(), proxy_sources(), strict=True):
        for name in names:
            facts[(name, target)] = proxy_round(
                table[(name, source)] * PROXY_MULTIPLIER
            )
    return facts


def build_proxy_events(
    names: Sequence[str], facts: dict[tuple[str, date], int], slices: dict[str, Any]
) -> list[dict[str, Any]]:
    rows: list[tuple[date, int, int]] = []
    zones_of = {name: list(slices["slices"][name]) for name in names}
    for week in proxy_weeks():
        for name in names:
            rows.extend(cell_events(facts[(name, week)], zones_of[name], week))
    rows.sort(key=lambda row: (row[0], row[1]))
    return [
        {
            "event_id": f"p-{seq:07d}",
            "zone_id": zone,
            "date": day.isoformat(),
            "trip_count": count,
        }
        for seq, (day, zone, count) in enumerate(rows)
    ]


def proxy_facts_csv(names: Sequence[str], facts: dict[tuple[str, date], int]) -> bytes:
    lines = ["week," + ",".join(names)]
    for week in proxy_weeks():
        lines.append(
            week.isoformat()
            + ","
            + ",".join(str(facts[(name, week)]) for name in names)
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


# ---------------------------------------------------------------------------
# Полоса опорных моделей
# ---------------------------------------------------------------------------

BAND_FEATURES = ("lag_1", "ma_4", "lag_52", "trend", "month_sin", "month_cos")
FIT_2016 = (date(2016, 1, 4), date(2016, 12, 26))  # 53 недели с полным лагом 52
FIT_97 = (date(2015, 2, 23), date(2016, 12, 26))  # 97 недель, лаг 52 = 0 у ранних
RANDOM_SPLIT_SEED = 0
RANDOM_SPLIT_SHARE = 0.2


def band_features(H: Any, week: date) -> list[list[float]]:
    """Шесть признаков аудита для всех срезов недели ``week``."""
    n = len(H.names)
    lag1 = H.row(week - WEEK)
    ma4 = [
        sum(values) / 4
        for values in zip(*(H.row(week - WEEK * j) for j in range(1, 5)), strict=True)
    ]
    source = week - timedelta(days=364)
    lag52 = H.row(source) if source >= OBSERVED_FROM else [0.0] * n
    trend_value = (week - OBSERVED_FROM).days / 364
    angle = 2 * math.pi * week.month / 12
    return [
        [lag1[i], ma4[i], lag52[i], trend_value, math.sin(angle), math.cos(angle)]
        for i in range(n)
    ]


class History:
    """``D(срез, неделя)`` для полосы: реальные недели до 2017 и (в режиме
    ``proxy``) факты прокси для недель 2017."""

    def __init__(
        self,
        names: Sequence[str],
        table: dict[tuple[str, date], int],
        proxy: dict[tuple[str, date], int] | None,
    ):
        self.names = list(names)
        self._table = table
        self._proxy = proxy or {}

    def d(self, name: str, week: date) -> float:
        if week < OBSERVED_FROM:
            return 0.0
        if (name, week) in self._proxy:
            return float(self._proxy[(name, week)])
        return float(self._table.get((name, week), 0))

    def row(self, week: date) -> list[float]:
        return [self.d(name, week) for name in self.names]


def band_ridge_fit(H: History, targets: Sequence[date]) -> list[float]:
    """Ridge со свободным членом, λ=10 на все коэффициенты (как в аудите)."""
    X = [row for week in targets for row in band_features(H, week)]
    y = [H.d(name, week) for week in targets for name in H.names]
    n = len(X)
    width = 7
    gram = [[0.0] * width for _ in range(width)]
    moment = [0.0] * width
    for row, target in zip(X, y, strict=True):
        x = [1.0, *row]
        for i in range(width):
            moment[i] += x[i] * target
            for j in range(i, width):
                gram[i][j] += x[i] * x[j]
    for i in range(width):
        for j in range(i):
            gram[i][j] = gram[j][i]
    matrix = [
        [gram[i][j] + (10.0 if i == j else 0.0) for j in range(width)]
        for i in range(width)
    ]
    return cholesky_solve(matrix, moment)


def band_ridge_predict(
    coef: Sequence[float], rows: Sequence[Sequence[float]]
) -> list[float]:
    return [
        max(0.0, coef[0] + sum(c * x for c, x in zip(coef[1:], row, strict=True)))
        for row in rows
    ]


def band_models(
    H: History, targets_full: Sequence[date], targets_lag: Sequence[date]
) -> dict[str, Any]:
    fitted = {
        "ridge": band_ridge_fit(H, targets_full),
        "ridge_lag52_zero": band_ridge_fit(H, targets_lag),
    }
    values = [H.d(name, week) for week in targets_lag for name in H.names]
    per_slice: dict[str, list[float]] = {name: [] for name in H.names}
    for week in targets_lag:
        for name in H.names:
            per_slice[name].append(H.d(name, week))
    medians = {name: _median(per_slice[name]) for name in H.names}
    global_median = _median(values)
    return {"fitted": fitted, "medians": medians, "global_median": global_median}


def _median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    n = len(ordered)
    return ordered[n // 2] if n % 2 else (ordered[n // 2 - 1] + ordered[n // 2]) / 2


def band_predict(
    H: History, models: dict[str, Any], week: date
) -> dict[str, list[float]]:
    rows = band_features(H, week)
    coef = models["fitted"]
    ridge = band_ridge_predict(coef["ridge"], rows)
    ridge_lag = band_ridge_predict(coef["ridge_lag52_zero"], rows)
    lag1 = [row[0] for row in rows]
    ma4 = [row[1] for row in rows]
    lag52 = [row[2] for row in rows]
    ma52 = [
        sum(H.d(name, week - WEEK * j) for j in range(1, 53)) / 52 for name in H.names
    ]
    seasonal = lag52
    prior = [
        max(0.0, s * (m4 / m52 if m52 > 0 else 1.0))
        for s, m4, m52 in zip(seasonal, ma4, ma52, strict=True)
    ]
    n = len(H.names)
    return {
        "naive_last": lag1,
        "naive_ma4": ma4,
        "seasonal_naive": seasonal,
        "seasonal_prior": prior,
        "ridge": ridge,
        "ridge_lag52_zero": ridge_lag,
        "ens_ridge_seasonal": [
            (a + b) / 2 for a, b in zip(ridge, seasonal, strict=True)
        ],
        "ens_ridge_lag52_zero_seasonal": [
            (a + b) / 2 for a, b in zip(ridge_lag, seasonal, strict=True)
        ],
        "const_slice_median": [models["medians"][name] for name in H.names],
        "const_global_median": [models["global_median"]] * n,
    }


def band_mae(
    predictions: dict[str, list[float]], facts: Sequence[Sequence[float]]
) -> dict[str, float]:
    return {
        name: sum(
            abs(p - f)
            for row, fact_row in zip(values, facts, strict=True)
            for p, f in zip(row, fact_row, strict=True)
        )
        / (len(facts) * len(facts[0]))
        for name, values in predictions.items()
    }


def band_windows(
    names: Sequence[str], table: dict[tuple[str, date], int], proxy: dict[tuple[str, date], int]
) -> dict[str, dict[str, Any]]:
    """Три окна оценки полосы и для каждого — история, обучающие недели
    (полный лаг 52 и «лаг 52 = 0»), оцениваемые недели и факты."""
    real = History(names, table, None)
    proxied = History(names, table, proxy)
    weeks_open = [
        week for week in sorted({w for _n, w in table}) if FIT_97[0] <= week <= FIT_97[1]
    ]
    fit_full = [week for week in weeks_open if FIT_2016[0] <= week <= FIT_2016[1]]
    rng = random.Random(RANDOM_SPLIT_SEED)
    sampled = sorted(rng.sample(weeks_open, int(len(weeks_open) * RANDOM_SPLIT_SHARE)))
    rest = [week for week in weeks_open if week not in sampled]
    return {
        # 1. Прокси: история до 2017 реальная, недели 2017 — факты прокси.
        "proxy": {
            "history": proxied,
            "fit_full": fit_full,
            "fit_lag": weeks_open,
            "eval": proxy_weeks(),
            "facts": [[float(proxy[(n, w)]) for n in names] for w in proxy_weeks()],
        },
        # 2. Рекомендуемый тест: реальные факты, обучение без validation-недель.
        "recommended_test": {
            "history": real,
            "fit_full": [week for week in fit_full if week <= date(2016, 9, 19)],
            "fit_lag": [week for week in weeks_open if week <= date(2016, 9, 19)],
            "eval": validation_weeks(),
            "facts": [[real.d(n, w) for n in names] for w in validation_weeks()],
        },
        # 3. Случайный сплит 20 % открытых недель (seed 0): обучение на
        #    остальных, лаги читают всю реальную таблицу — «лёгкая самопроверка».
        "random_split": {
            "history": real,
            "fit_full": rest,
            "fit_lag": rest,
            "eval": sampled,
            "facts": [[real.d(n, w) for n in names] for w in sampled],
        },
    }


def build_band(
    names: Sequence[str],
    table: dict[tuple[str, date], int],
    proxy: dict[tuple[str, date], int],
    hgb: dict[str, Any] | None,
) -> dict[str, Any]:
    """Полоса на трёх окнах (``band_windows``); модели без обучения считаются
    напрямую, ridge — на месте, записи hgb приходят из ``band_hgb.py``."""
    model_order = [
        "ridge",
        "ens_ridge_lag52_zero_seasonal",
        "naive_ma4",
        "naive_last",
        "hgb",
        "ens_ridge_seasonal",
        "ridge_lag52_zero",
        "seasonal_prior",
        "hgb_lag52_zero",
        "seasonal_naive",
        "const_slice_median",
        "const_global_median",
    ]
    windows: dict[str, Any] = {}
    for label, spec in band_windows(names, table, proxy).items():
        H = spec["history"]
        models = band_models(H, spec["fit_full"], spec["fit_lag"])
        preds: dict[str, list[list[float]]] = {
            name: [] for name in band_predict(H, models, spec["eval"][0])
        }
        for week in spec["eval"]:
            for name, values in band_predict(H, models, week).items():
                preds[name].append(values)
        entry: dict[str, Any] = {
            "pairs": len(spec["eval"]) * len(names),
            "mae": band_mae(preds, spec["facts"]),
        }
        if "weeks" in spec or label == "random_split":
            entry["weeks"] = [week.isoformat() for week in spec["eval"]]
        windows[label] = entry
    if hgb:
        for window, entries in hgb["mae"].items():
            if window in windows:
                windows[window]["mae"].update(entries)
    for window in windows.values():
        window["ranking"] = sorted(
            window["mae"],
            key=lambda name: (
                window["mae"][name],
                model_order.index(name) if name in model_order else 99,
            ),
        )
    return {
        "schema": "hw6-proxy-band-v1",
        "proxy": {
            "target_first": PROXY_TARGET_FIRST.isoformat(),
            "weeks": PROXY_WEEKS,
            "multiplier": PROXY_MULTIPLIER,
            "source_first": PROXY_SOURCE_FIRST.isoformat(),
            "rule": "fact(срез, w) = round(0.79 · D(срез, w − 728 дней)); история до 2017-01-02 реальная; лаги внутри 2017 читают уже раскрытые недели прокси",
        },
        "features": list(BAND_FEATURES),
        "models": {
            "naive_last": "D(w − 7)",
            "naive_ma4": "среднее D(w − 7j), j = 1…4",
            "seasonal_naive": "D(w − 364); 0, если недели нет в истории",
            "seasonal_prior": "D(w − 364) · ma4 / ma52, ma52 — среднее 52 недель, ≥ 0",
            "ridge": "ridge со свободным членом, λ = 10, 6 признаков, обучение на 53 неделях 2016 (лаг 52 полный)",
            "ridge_lag52_zero": "та же ridge, обучение на 97 неделях 2015-02-23 … 2016-12-26 (лаг 52 = 0 у ранних строк)",
            "hgb": "HistGradientBoostingRegressor(max_iter=200, learning_rate=0.05, max_depth=4, random_state=0), те же строки и признаки, что у ridge",
            "hgb_lag52_zero": "тот же hgb на строках ridge_lag52_zero",
            "ens_ridge_seasonal": "0.5 · (ridge + seasonal_naive)",
            "ens_ridge_lag52_zero_seasonal": "0.5 · (ridge_lag52_zero + seasonal_naive)",
            "const_slice_median": "медиана спроса среза по обучающим неделям",
            "const_global_median": "глобальная медиана по обучающим неделям",
        },
        "windows": windows,
        "hgb_source": hgb["source"] if hgb else None,
        "declared": {
            "ordering": "Порядок опорных моделей на прокси совпадает с их порядком на скрытой проверке (объявление курса по аудиту; числа скрытой проверки не публикуются).",
            "families_hidden": {
                "pass": [
                    "трендовые модели: тренд, сезонность и лаги (ridge с полным лагом 52)"
                ],
                "fail": [
                    "наивные (naive_last, naive_ma4)",
                    "сезонный наивный и простой сезонный prior без экстраполяции тренда",
                    "константы (медианы)",
                    "модели с испорченным лагом 52 (ridge_lag52_zero, hgb_lag52_zero)",
                    "hgb",
                ],
            },
            "rule": "Прокси — ориентир, не порог: смотрите место своей модели в полосе, а не абсолютное число; MAE на прокси с порогом скора не сравнивается.",
        },
    }


# ---------------------------------------------------------------------------
# Сборка
# ---------------------------------------------------------------------------


def request_document(train_sha256: str, test_sha256: str) -> dict[str, Any]:
    return {
        "contract_version": CONTRACT,
        "observed_from": OBSERVED_FROM.isoformat(),
        "observed_until": OBSERVED_UNTIL.isoformat(),
        "train_from": TRAIN_FROM.isoformat(),
        "eval_from": EVAL_FROM.isoformat(),
        "reference_until": REFERENCE_UNTIL.isoformat(),
        "corpora_sha256": {
            "train": train_sha256,
            "test_recommended": test_sha256,
            "check": None,
        },
        "policy": dict(POLICY),
    }


def expected_document(
    scenarios: dict[str, Any],
    validation: dict[str, Any],
    fitted: dict[str, dict[str, float]],
    report: dict[str, float],
) -> dict[str, Any]:
    """``expected.json``: независимые ожидания по номеру шага каждого сценария."""
    return {
        "contract": CONTRACT,
        "method": (
            "Независимый расчёт по тексту контракта (tools/scenarios.py): исходы событий и счётчики §6 "
            "(порядок: схема → идентичность → закрытие → суточная пара), недельный спрос §3, зрелость §9 "
            "(now и closed_until), MAE/RMSE по сохранённым value и версии на момент записи, сдвиг §10 "
            "(90 дней полных недель, half-L1 долей, заморозка), правило допуска §11 (<= на границе, 1e-9), "
            "триггер переобучения §11 (оконное n против накопительного). Значения прогнозов известны только "
            "для курсных кандидатов: weights.json, value = max(0, bias + Σ coefᵢ·xᵢ) на курсовых признаках "
            "(схема — в validation.json, определения — в SCENARIOS.md); для собственной модели студента "
            "ожидания структурные."
        ),
        "tolerance": 1e-9,
        "course_candidates": {
            role: {
                "model_name": spec["model_name"],
                "model_version": spec["model_version"],
                "mae_validation": report[role],
                "coefficients": fitted[role]["coefficients"],
                "bias": fitted[role]["bias"],
            }
            for role, spec in zip(("fixture", "suitable", "unsuitable"), CANDIDATES, strict=True)
        },
        "validation_shift": VALIDATION_SHIFT,
        "delta": POLICY["delta"],
        "delta_edge": report["fixture"] - report["suitable"],
        "scenarios": {
            sc.name: {
                "file": f"scenarios/{sc.name}.json",
                "class": sc.klass,
                "steps": len(sc.steps),
                "expectations": sc.expected,
            }
            for sc in scenarios.values()
        },
    }


def sha256sums() -> bytes:
    """``data/sha256sums.txt``: все файлы data/, кроме самого списка, каталога
    ``runbook/`` (его ведёт отдельный материал курса) и кэшей Python."""
    lines = []
    for path in sorted(DATA.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(DATA)
        if relative.as_posix() == "sha256sums.txt" or relative.parts[0] == "runbook":
            continue
        if "__pycache__" in relative.parts or path.suffix == ".pyc":
            continue
        lines.append(f"{sha256_bytes(path.read_bytes())}  {relative.as_posix()}\n")
    return "".join(lines).encode("utf-8")


def _write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Генератор курсовых данных HW6")
    parser.add_argument(
        "--weekly-slices", type=Path, required=True, help="weekly_slices.csv аудита"
    )
    parser.add_argument(
        "--slices",
        type=Path,
        default=None,
        help="курсовая slices.json (по умолчанию — data/slices.json)",
    )
    parser.add_argument(
        "--hgb-band",
        type=Path,
        default=TOOLS / "hgb_band.json",
        help="записи hgb из band_hgb.py",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="только сверить собранное с источником, ничего не писать",
    )
    args = parser.parse_args(argv)

    names, weeks, table = load_weekly_table(args.weekly_slices)
    slices, slices_bytes = load_course_slices(args.slices)
    if names != list(slices["slices"]):
        raise SystemExit("порядок срезов в weekly_slices.csv и slices.json различается")
    zone_to_slice = {zone: name for name in names for zone in slices["slices"][name]}

    covered = [week for week in weeks if OBSERVED_FROM <= week < OPEN_END]
    vw = validation_weeks()
    # Полная декомпозиция 105 недель (переходная неделя 2016-12-26 целиком, с
    # воскресеньем 2017-01-01): сумма событий по (срез, неделя) равна таблице.
    full = events_of_table(names, covered, table, slices)
    sums = weekly_sums(full, zone_to_slice)
    for week in covered:
        for name in names:
            if sums.get((name, week), 0) != table[(name, week)]:
                raise SystemExit(f"сумма событий ≠ таблице: {name} {week}")
    # Открытая история — события с date < 2017-01-01 (переходная неделя в ней
    # неполная: шесть дней); обучающий корпус — та же история без недель
    # validation (как HW6_INPUT_DIR/train/events.jsonl на сервере).
    open_days = {
        event["event_id"]
        for event in full
        if date.fromisoformat(event["date"]) < OPEN_END
    }
    history = [event for event in full if event["event_id"] in open_days]
    train = [
        event
        for event in history
        if week_start(date.fromisoformat(event["date"])) not in set(vw)
    ]
    if len(history) != 192_655 or len(train) != 181_525:
        raise SystemExit(
            f"неожиданное число событий: history {len(history)}, train {len(train)}"
        )
    train_sums = weekly_sums(train, zone_to_slice)
    for week in covered:
        if week in vw or week == covered[-1]:
            continue
        for name in names:
            if train_sums.get((name, week), 0) != table[(name, week)]:
                raise SystemExit(f"сумма событий train ≠ таблице: {name} {week}")

    history_bytes = events_bytes(history)
    train_bytes = events_bytes(train)
    train_sha256 = sha256_bytes(train_bytes)
    test_events = [
        event
        for event in history
        if date.fromisoformat(event["date"]) >= vw[0]
        and date.fromisoformat(event["date"]) < vw[-1] + WEEK
    ]
    test_sha256 = sha256_bytes(events_bytes(test_events))

    features = Features(
        names, {key: value for key, value in table.items() if key[1] < OPEN_END}
    )
    validation = build_validation(features)
    fitted = fit_candidates(features)
    report = check_candidates(features, fitted, validation)
    proxy = proxy_facts(names, table)
    proxy_events = build_proxy_events(names, proxy, slices)
    proxy_sums = weekly_sums(proxy_events, zone_to_slice)
    for week in proxy_weeks():
        for name in names:
            if proxy_sums.get((name, week), 0) != proxy[(name, week)]:
                raise SystemExit(f"сумма событий прокси ≠ факту: {name} {week}")
    hgb = None
    if args.hgb_band and args.hgb_band.is_file():
        hgb = json.loads(args.hgb_band.read_text(encoding="utf-8"))
    band = build_band(names, table, proxy, hgb)

    # Открытые сценарии и независимые ожидания (tools/scenarios.py, scenario_defs.py).
    import scenario_defs

    ctx = scenario_defs.Ctx(names, slices, fitted, POLICY, history, validation, band, report)
    scenarios = scenario_defs.build_all(ctx)
    facts = {
        "scenarios": len(scenarios),
        "history_events": len(history),
        "train_events": len(train),
        "train_sha256": train_sha256,
        "test_recommended_sha256": test_sha256,
        "proxy_events": len(proxy_events),
        "proxy_sha256": sha256_bytes(events_bytes(proxy_events)),
        "mae_validation": report,
        "coefficients": fitted,
        "band": band,
    }
    if args.check:
        print(
            json.dumps(
                {
                    key: value
                    for key, value in facts.items()
                    if key not in ("band", "coefficients")
                },
                indent=2,
                ensure_ascii=False,
            )
        )
        return 0

    outputs: dict[str, bytes] = {
        "slices.json": slices_bytes,
        "history/events.jsonl.gz": gzip_bytes(history_bytes),
        "train/events.jsonl.gz": gzip_bytes(train_bytes),
        "validation.json": _json(validation),
        "proxy/events.jsonl.gz": gzip_bytes(events_bytes(proxy_events)),
        "proxy/facts.csv": proxy_facts_csv(names, proxy),
        "proxy/band.json": _json(band),
        "request.json": _json(request_document(train_sha256, test_sha256)),
        **build_candidates(fitted, features),
        **{f"scenarios/{sc.name}.json": _json(sc.document()) for sc in scenarios.values()},
        "expected.json": _json(expected_document(scenarios, validation, fitted, report)),
    }
    for relative, data in outputs.items():
        _write(DATA / relative, data)
    _write(DATA / "sha256sums.txt", sha256sums())
    (TOOLS / "build_facts.json").write_bytes(
        _json({key: value for key, value in facts.items() if key != "band"})
    )
    print(
        json.dumps(
            {
                "written": sorted(outputs),
                "scenarios": len(scenarios),
                "history_events": len(history),
                "train_events": len(train),
                "train_sha256": train_sha256,
                "proxy_events": len(proxy_events),
                "mae_validation": {
                    role: round(value, 3) for role, value in report.items()
                },
                "proxy_band": {
                    name: round(value, 1)
                    for name, value in band["windows"]["proxy"]["mae"].items()
                },
            },
            indent=2,
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
