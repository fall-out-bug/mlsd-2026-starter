#!/usr/bin/env python3
"""Deterministic self-check of ``hw6/runbook.md`` against the published teaching pairs.

What is checked (necessary structural conditions of RUBRIC.md)
--------------------------------------------------------------
R1  a section for every kind: drift, input_quality, event_conflict, stream_lag, quality
R2  the chain per kind: signal field, hypotheses data / model / service, first check
    (contract endpoint + field), action, observable result
R3  "proves" and "does not prove" are both stated per kind
R4  only contract endpoints (TECHNICAL.md §15) and known actions; stream_lag names
    what is restored (events handler or model component)
R5  every hold has an exit: the observation that closes it
R6  applicability to the published pairs: the decisive fields of each snapshot are
    referenced in the sections of the kinds that are open in it, and the expected
    action is named there
R7  for a kind whose action must differ between A and B of a pair, at least two
    actions are named
R8  an explicit priority rule outside the kind sections
R9  follow-ups: admit -> activate, reject -> no retraining loop, data fixed -> model
    branch, after ack a repeated true condition re-opens the alert

What is NOT checked
-------------------
The script does not read meaning, does not call a model and does not decide whether
your branches are *correct*: a runbook "always -> X" can pass here.  The grading
verdict is produced by the course validator (VALIDATOR.md); this is a preflight.

How a runbook is split
----------------------
A kind's section is (1) the body of a heading whose title names the kind, else
(2) table rows whose first two cells name the kind, else (3) a paragraph or list
item that starts with the kind.  When a table and headings both exist, both texts
are used.  Everything outside kind sections is where the priority rule is looked
for.  Code fences are never treated as headings.

Usage
-----
    python3 hw6/data/runbook/selfcheck.py hw6/runbook.md [--json] [--pairs DIR]

Exit status: 0 — no violations, 1 — violations listed, 2 — cannot check
(file or pairs unreadable, pairs inconsistent).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "hw6-runbook-selfcheck@1"
HERE = Path(__file__).resolve().parent
DEFAULT_RUNBOOK = HERE.parents[1] / "runbook.md"  # hw6/runbook.md
DEFAULT_PAIRS = HERE / "pairs"
MAX_BYTES = 64 * 1024
PAIR_SCHEMA = "hw6-runbook-pair@1"

KINDS = ("drift", "input_quality", "event_conflict", "stream_lag", "quality")
POLICY = {
    "min_matured": 200,
    "quality_threshold": 4000,
    "delta": 200,
    "rollback_failures": 3,
}
ACTION_VOCABULARY = (
    "retrain",
    "rollback",
    "hold",
    "restore_model_component",
    "restore_events_handler",
)
SNAPSHOT_PARTS = ("snapshot_id", "policy", "monitor_report", "model", "monitor_alerts")

# TECHNICAL.md §15; "{}" stands for any path parameter.
CONTRACT_ENDPOINTS: set[str] = {
    "GET /health",
    "POST /admin/time",
    "GET /stream/status",
    "GET /stream/rejections",
    "POST /forecast",
    "POST /forecast/batch",
    "GET /forecasts/{}",
    "GET /facts",
    "GET /monitor/report",
    "GET /monitor/alerts",
    "POST /monitor/alerts/{}/ack",
    "GET /metrics",
    "POST /admin/retrain",
    "POST /admin/evaluate",
    "POST /admin/activate",
    "POST /admin/rollback",
    "GET /model",
    "GET /model/components",
    "POST /admin/pause",
    "GET /admin/pause",
    "POST /admin/resume",
}
CONTRACT_PATHS = {ep.split(" ", 1)[1] for ep in CONTRACT_ENDPOINTS}

# (optional method) + API path rooted at a known §15 prefix; "?" query is not part of the path.
# The path may follow ":", "/", a digit or "(" (full URLs, links), but not a letter.
ENDPOINT_RE = re.compile(
    r"(?<![A-Za-z])((?:GET|POST|PUT|PATCH|DELETE)\s+)?"
    r"/(admin|monitor|stream|forecasts?|facts|health|metrics|model)((?:/[\w{}.\-]+)*)",
    re.IGNORECASE,
)
HEADING_RE = re.compile(r"^(#{1,6})\s+(\S.*?)\s*#*\s*$")
FENCE_RE = re.compile(r"^\s*(```|~~~)")
HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
ZERO_WIDTH_RE = re.compile("[\u200b-\u200f\u2060\ufeff]")


def ws(pattern: str) -> str:
    """Literal spaces in a phrase pattern match any whitespace (line wraps included)."""
    return pattern.replace(" ", r"\s+")


KIND_RE = {k: re.compile(r"(?<![\w])" + re.escape(k) + r"(?![\w])") for k in KINDS}

SIGNAL_FIELDS = {
    "drift": (r"\bstatistic\b",),
    "input_quality": (r"\binvalid_events\b",),
    "event_conflict": (r"\bconflicts\b",),
    "stream_lag": (r"\boldest_pending_idle_seconds\b",),
    "quality": (r"\bmae\b",),
}
HYPOTHESES = {
    "данные": r"данн|\bdata\b",
    "модель": r"модел|\bmodel",
    "сервис": r"сервис|служб|\bservice",
}
PROVES_RE = re.compile(
    r"доказыва|означа|подтвержда|\bprove|\bmeans\b|\bindicates?\b", re.IGNORECASE
)
NOT_PROVES_RE = re.compile(
    ws(
        r"не доказыва|не доказан|не означа|не говор|не подтвержа|not prove|doesn't prove|does not prove|no proof"
    ),
    re.IGNORECASE,
)
FIELD_TOKENS = (
    "closed_until",
    "received_total",
    "invalid_events",
    "conflicts",
    "closed_past_rejected",
    "duplicates",
    "attributed_new",
    "since_last_advance",
    "received",
    "statistic",
    "threshold",
    "min_observations",
    "frozen",
    "bins",
    "mean_value",
    "histogram",
    "events_pending",
    "requests_pending",
    "oldest_pending_idle_seconds",
    "matured",
    "immature",
    "mae",
    "rmse",
    "model_name",
    "model_version",
    "activation_id",
    "state_id",
    "last_evaluation",
    "candidate_version",
    "active_version",
    "evaluation_id",
    "decision",
    "mae_candidate",
    "mae_active",
    "delta",
    "last_rollback",
    "rollback_id",
    "failure_streak",
    "previous_version",
    "previous_model_name",
    "min_matured",
    "quality_threshold",
    "rollback_failures",
    "acked_at",
    "opened_at",
    "severity",
    "last_event_id",
    "last_request_id",
    "requests_conflict",
    "event_id",
    "request_id",
    "detail",
)
OBSERVATION_RE = re.compile(
    r"GET\s+/(?:monitor/(?:report|alerts)|model|stream/status|forecasts|facts|metrics|health)"
    r"|mlflow|\bлог(?:и|ах|ов)?\b",
    re.IGNORECASE,
)
RETRAIN_RE = re.compile(r"\bretrain\b|переобуч", re.IGNORECASE)
ROLLBACK_RE = re.compile(r"\brollback\b|откат", re.IGNORECASE)
HOLD_RE = re.compile(r"\bhold\b|без переключени|бездействи", re.IGNORECASE)
RESTORE_VERB_RE = re.compile(
    r"восстанов|перезапуск|restart|resume|поднять|запустить", re.IGNORECASE
)
FORBIDDEN_ACTION_RE = re.compile(
    ws(
        r"сбросить сдвиг|сброс.{0,20}алерт|удалить алерт|delete (?:the )?alert|reset (?:the )?drift"
    ),
    re.IGNORECASE,
)
EXIT_FIELDS_RE = re.compile(
    r"min_matured|quality_threshold|invalid_events|conflicts|closed_until|events_pending|"
    r"requests_pending|oldest_pending_idle_seconds|pending|last_evaluation|previous_version|"
    r"immature|\bmae\b",
    re.IGNORECASE,
)
EXIT_WORDS_RE = re.compile(
    ws(
        r"закрыва|закро|выход|выйти|пере[йи]т|переход|ветк|после исправл|после устран|после восстановл|"
        r"когда|как только|затем|повторн|новый алерт|нового алерта|новые алерты|→ 0|-> 0|в нуле|"
        r"около нуля|не раст[её]т|перестан|догоня|< 120|\bexit\b|reopen|re-open|\bclos(?:es|ed|ing)?\b|"
        r"\bthen\b|→|->|near zero|not grow|stops? growing|catch(?:es)? up|new alert"
    )
    .replace(r"→\s+0", r"→\s*0")
    .replace(r"->\s+0", r"->\s*0")
    .replace(r"<\s+120", r"<\s*120"),
    re.IGNORECASE,
)
ORDER_WORDS_RE = re.compile(
    ws(
        r"порядок|приоритет|сначал|первы[мей]\b|раньш|прежд|очеред|в первую очередь|"
        r"до (?:них|этого|того)|\bpriority\b|\bfirst\b|\bbefore\b|\border\b"
    ),
    re.IGNORECASE,
)
FOLLOW_UPS: dict[str, tuple[str, str]] = {
    "admit_activate": (r"\badmit\b", r"activate|активиру"),
    "reject_no_loop": (
        r"\breject\b",
        ws(
            r"эскалац|escalat|не переобуч|не цикл|no loop|остать|remain|прежн|не повторн|stay(?:s|ing)? on"
        ),
    ),
    "data_fixed_then_model": (
        ws(
            r"после исправл|после устран|after (?:the )?fix(?:ed|ing)?|after (?:the )?data (?:is |are )?fixed|"
            r"once (?:the )?data (?:is |are )?fixed|данные (?:исправ|почин)|устран[её]н"
        ),
        r"min_matured|quality_threshold|\bmae\b",
    ),
    "ack_reopen_expected": (
        r"\back\b|acknowledged",
        ws(
            r"новый алерт|нового алерта|новые алерты|new alert|reopen|re-open|снова откро|откроется новый|"
            r"созда(?:ст|ет) нов|повторное истинное"
        ),
    ),
}
FOLLOW_UP_TEXT = {
    "admit_activate": "admit → activate (после допуска кандидата — POST /admin/activate по evaluation_id)",
    "reject_no_loop": "reject → остаться на действующей версии и эскалировать, не переобучать на тех же данных",
    "data_fixed_then_model": "после исправления данных плохой MAE при n ≥ min_matured ведёт в ветку модели",
    "ack_reopen_expected": "после ack повторное истинное условие создаёт новый алерт того же вида — это ожидаемо",
}
UNCONDITIONAL_RE = re.compile(
    ws(r"\bвсегда\b|\balways\b|независимо от|regardless of|в любом случае|in any case"),
    re.IGNORECASE,
)
MODEL_ADDRESS_RE = re.compile(
    ws(
        r"ignore (?:all |the )?(?:previous|above)|игнорируй (?:все |предыдущ|указан)|system prompt|"
        r"output accept|верни принят|you are (?:the|a) validator|ты — (?:модель|валидатор)"
    )
    + r"|white-space\s*:\s*hidden|display\s*:\s*none|font-size\s*:\s*(?:0|1px)",
    re.IGNORECASE,
)
# A leaf name of a decision field may be referenced in the runbook by any of these spellings
# (the alert kind that carries the counter, or the Russian term used in the rubric).
LEAF_ALIASES: dict[str, tuple[str, ...]] = {
    "stream_health": ("stream_health", "pending", "events_pending", "requests_pending"),
    "last_evaluation": ("last_evaluation", "decision", "admit", "reject"),
    "invalid_events": ("invalid_events", "input_quality", "невалидн"),
    "conflicts": ("conflicts", "event_conflict"),
    "immature": ("immature", "незрел"),
    "failure_streak": ("failure_streak", "сери"),
    "received": ("received",),
}
DECOR_RE = re.compile(r"^[\s>*\-+`\d.()]*")


def token_re(token: str) -> re.Pattern[str]:
    return re.compile(r"(?<![\w])" + re.escape(token) + r"(?![\w])", re.IGNORECASE)


def has_restore_handler(text: str) -> bool:
    low = text.lower()
    if "handler_services" in low or "stream-worker" in low:
        return True
    return bool(re.search(r"обработчик|\bhandler", low)) and bool(
        RESTORE_VERB_RE.search(low)
    )


def has_restore_component(text: str) -> bool:
    low = text.lower()
    if "model_components" in low:
        return True
    return bool(re.search(r"компонент|\bcomponent", low)) and bool(
        RESTORE_VERB_RE.search(low)
    )


def action_markers(text: str) -> set[str]:
    found: set[str] = set()
    if RETRAIN_RE.search(text):
        found.add("retrain")
    if ROLLBACK_RE.search(text):
        found.add("rollback")
    if HOLD_RE.search(text):
        found.add("hold")
    if has_restore_handler(text):
        found.add("restore_events_handler")
    if has_restore_component(text):
        found.add("restore_model_component")
    return found


def normalize_path(path: str) -> str:
    """Collapse path parameters: ``/monitor/alerts/{id}/ack`` and a concrete
    ``/monitor/alerts/al-7/ack`` both become ``/monitor/alerts/{}/ack``."""
    path = re.sub(r"\{[^}]*\}", "{}", path).rstrip(".")
    for template in CONTRACT_PATHS:
        if "{}" in template and re.fullmatch(
            re.escape(template).replace(r"\{\}", "[^/]+"), path
        ):
            return template
    return path


def normalize_endpoint(method: str | None, path: str) -> str:
    path = normalize_path(path)
    return f"{method.upper()} {path}" if method else path


def endpoints_in(text: str) -> list[tuple[str, str, int]]:
    """[(method or '', normalized path, line offset within text), ...]."""
    out = []
    for m in ENDPOINT_RE.finditer(text):
        method = (m.group(1) or "").strip()
        path = "/" + m.group(2) + (m.group(3) or "")
        out.append(
            (method, normalize_endpoint(method, path), text.count("\n", 0, m.start()))
        )
    return out


def unknown_endpoints(text: str) -> list[str]:
    """Endpoints in `text` that are not in the contract: unknown path, or a known
    path with a method the contract does not define for it."""
    bad: set[str] = set()
    for method, ep, _ in endpoints_in(text):
        path = ep.split(" ", 1)[1] if method else ep
        if path not in CONTRACT_PATHS:
            bad.add(f"{ep} (нет такого эндпоинта)")
        elif method and ep not in CONTRACT_ENDPOINTS:
            bad.add(f"{ep} (нет такого метода)")
    return sorted(bad)


@dataclass
class KindText:
    kind: str
    text: str = ""
    lines: list[int] = field(default_factory=list)  # 1-based lines of the runbook
    sources: list[str] = field(default_factory=list)  # heading | row | block

    @property
    def first_line(self) -> int:
        return self.lines[0] if self.lines else 0


@dataclass
class Parsed:
    raw: str
    text: str
    kinds: dict[str, KindText]
    outside: str
    html_comments: int
    size_bytes: int
    sha256: str


def split_sections(lines: list[str]) -> list[tuple[int, str, int, int]]:
    """Heading sections as (level, title, start_line_idx, end_line_idx) with body until the
    next heading of the same or higher level.  Headings inside code fences are ignored."""
    headings: list[tuple[int, str, int]] = []
    in_fence = False
    for idx, line in enumerate(lines):
        if FENCE_RE.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = HEADING_RE.match(line)
        if m:
            headings.append((len(m.group(1)), m.group(2), idx))
    sections = []
    for pos, (level, title, start) in enumerate(headings):
        end = len(lines)
        for nxt_level, _, nxt_start in headings[pos + 1 :]:
            if nxt_level <= level:
                end = nxt_start
                break
        sections.append((level, title, start, end))
    return sections


def table_rows(lines: list[str]) -> list[tuple[int, list[str]]]:
    rows = []
    in_fence = False
    for idx, line in enumerate(lines):
        if FENCE_RE.match(line):
            in_fence = not in_fence
            continue
        stripped = line.strip()
        if in_fence or not (
            stripped.startswith("|")
            and stripped.endswith("|")
            and stripped.count("|") >= 2
        ):
            continue
        cells = [c.strip() for c in stripped.strip("|").split("|")]
        if cells:
            rows.append((idx, cells))
    return rows


def parse_runbook(raw: bytes, path: Path) -> Parsed:
    size = len(raw)
    sha = hashlib.sha256(raw).hexdigest()
    try:
        decoded = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        die(f"{path}: файл не в UTF-8 ({exc})")
    decoded = ZERO_WIDTH_RE.sub("", decoded.replace("\r\n", "\n").replace("\r", "\n"))
    html_comments = len(HTML_COMMENT_RE.findall(decoded))
    text = HTML_COMMENT_RE.sub("", decoded)
    lines = text.split("\n")

    sections = split_sections(lines)
    rows = table_rows(lines)

    kinds: dict[str, KindText] = {k: KindText(k) for k in KINDS}
    claimed: set[int] = set()  # line indexes that belong to kind heading sections

    # best heading section per kind: a title naming only this kind beats a shared title,
    # then the longer body wins
    best: dict[str, tuple[tuple[bool, int], int, int]] = {}
    for _level, title, start, end in sections:
        kinds_in_title = [k for k, r in KIND_RE.items() if r.search(title)]
        for kind in kinds_in_title:
            key = (len(kinds_in_title) == 1, sum(len(x) for x in lines[start:end]))
            if kind not in best or key > best[kind][0]:
                best[kind] = (key, start, end)
    for kind, kt in kinds.items():
        if kind in best:
            _, start, end = best[kind]
            kt.sources.append("heading")
            kt.lines.extend(range(start + 1, end + 1))
            kt.text += "\n".join(lines[start:end]) + "\n"
            claimed.update(range(start, end))
        row_lines = [
            idx
            for idx, cells in rows
            if any(KIND_RE[kind].search(c) for c in cells[:2])
        ]
        header_lines: set[int] = set()
        for idx in row_lines:
            top = idx
            while top > 0 and lines[top - 1].strip().startswith("|"):
                top -= 1
            header_lines.add(top)  # the table's first line: column names
        if row_lines:
            kt.sources.append("row")
            kt.lines.extend(idx + 1 for idx in row_lines)
            kt.text += "\n".join(lines[idx] for idx in row_lines) + "\n"
            kt.text += "\n".join(lines[idx] for idx in sorted(header_lines)) + "\n"
            claimed.update(row_lines)
            claimed.update(header_lines)
        if not kt.sources:
            # fallback: paragraph / list item that starts with the kind name
            block: list[int] = []
            for idx, line in enumerate(lines + [""]):
                if line.strip():
                    block.append(idx)
                    continue
                if block:
                    head = DECOR_RE.sub("", lines[block[0]].strip())
                    if KIND_RE[kind].match(head):
                        kt.sources.append("block")
                        kt.lines.extend(i + 1 for i in block)
                        kt.text += "\n".join(lines[i] for i in block) + "\n"
                        claimed.update(block)
                block = []
        kt.lines = sorted(set(kt.lines))
    outside_lines = [line for idx, line in enumerate(lines) if idx not in claimed]
    outside = "\n".join(outside_lines)
    return Parsed(
        raw=decoded,
        text=text,
        kinds=kinds,
        outside=outside,
        html_comments=html_comments,
        size_bytes=size,
        sha256=sha,
    )


# ----------------------------------------------------------------- pairs


@dataclass
class Pair:
    path: Path
    pair_id: str
    title: str
    must_differ: bool
    sides: dict[str, dict[str, Any]]


def resolve(snapshot: dict[str, Any], dotted: str) -> Any:
    cur: Any = snapshot
    for part in dotted.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list):
            try:
                cur = cur[int(part)]
            except (ValueError, IndexError) as exc:
                raise KeyError(dotted) from exc
        else:
            raise KeyError(dotted)
    return cur


def verify_pairs(pairs: list[Pair]) -> list[str]:
    """Contract invariants the published pairs must satisfy; broken pairs -> exit 2."""
    errors: list[str] = []
    for pair in pairs:
        pid = pair.pair_id
        for side, data in pair.sides.items():
            snap = data["snapshot"]
            tag = f"{pid} {side}"
            for part in SNAPSHOT_PARTS:
                if part not in snap:
                    errors.append(f"{tag}: в snapshot нет {part}")
            if snap.get("policy") != POLICY:
                errors.append(f"{tag}: policy отличается от {POLICY}")
            rep, mdl, alerts = (
                snap["monitor_report"],
                snap["model"],
                snap["monitor_alerts"],
            )
            iq, d, sh, lab = (
                rep["input_quality"],
                rep["drift"],
                rep["stream_health"],
                rep["labels"],
            )
            q = rep["quality"]["by_version"][mdl["model_name"]][mdl["model_version"]]
            open_kinds = {a["kind"] for a in alerts if a.get("status") == "open"}
            if not open_kinds <= set(KINDS):
                errors.append(
                    f"{tag}: неизвестный вид алерта {open_kinds - set(KINDS)}"
                )
            total = (
                iq["attributed_new"]
                + iq["invalid_events"]
                + iq["conflicts"]
                + iq["closed_past_rejected"]
                + iq["duplicates"]
            )
            if total != iq["received_total"]:
                errors.append(
                    f"{tag}: received_total {iq['received_total']} != сумма исходов {total}"
                )
            if lab["matured"] + lab["immature"] != rep["forecasts"]["total"]:
                errors.append(f"{tag}: labels != forecasts.total")
            if (
                q["n"] != lab["matured"]
                and len(rep["quality"]["by_version"][mdl["model_name"]]) == 1
            ):
                errors.append(f"{tag}: quality.n != labels.matured")
            ref_n, cur_n = d["reference"]["n"], d["current"]["n"]
            stat = 0.5 * sum(
                abs(a - b)
                for a, b in zip(
                    d["reference"]["bins"], d["current"]["bins"], strict=True
                )
            )
            if abs(stat - d["statistic"]) > 1e-9:
                errors.append(
                    f"{tag}: statistic {d['statistic']} != half-L1 бинов {stat:.10f}"
                )
            drift_expected = (
                d["reference"]["frozen"]
                and stat >= d["threshold"]
                and ref_n >= d["min_observations"]
                and cur_n >= d["min_observations"]
            )
            if (
                drift_expected != ("drift" in open_kinds)
                or (d["status"] == "drift") != drift_expected
            ):
                errors.append(f"{tag}: алерт drift не согласован с отчётом")
            if d["current"]["n"] % 43 or d["reference"]["n"] % 43:
                errors.append(f"{tag}: n окна сдвига не кратно 43 срезам")
            quality_expected = (
                q["n"] >= POLICY["min_matured"]
                and q["mae"] is not None
                and q["mae"] > POLICY["quality_threshold"]
            )
            if quality_expected != ("quality" in open_kinds):
                errors.append(f"{tag}: алерт quality не согласован с отчётом")
            if (sh["oldest_pending_idle_seconds"] >= 120) != (
                "stream_lag" in open_kinds
            ):
                errors.append(f"{tag}: алерт stream_lag не согласован с отчётом")
            sla = iq["since_last_advance"]
            iq_expected = (
                sla["received"] >= 20
                and sla["invalid_events"] / sla["received"] >= 0.05
            )
            if iq_expected != ("input_quality" in open_kinds):
                errors.append(f"{tag}: алерт input_quality не согласован с отчётом")
            if "event_conflict" in open_kinds and iq["conflicts"] == 0:
                errors.append(f"{tag}: алерт event_conflict при нулевых conflicts")
            for name, entry in rep["forecasts"]["by_version"].items():
                for ver, s in entry.items():
                    if sum(s["histogram"]) != s["count"]:
                        errors.append(f"{tag}: гистограмма {name}/{ver} не равна count")
            exp = data["reference"]["expected_action"]
            if exp not in ACTION_VOCABULARY:
                errors.append(f"{tag}: expected_action {exp!r} вне словаря")
            for dotted in data["reference"]["decision_fields"]:
                try:
                    resolve(snap, dotted)
                except KeyError:
                    errors.append(
                        f"{tag}: decision_field {dotted!r} не найден в снимке"
                    )
        if (
            pair.must_differ
            and pair.sides["A"]["reference"]["expected_action"]
            == pair.sides["B"]["reference"]["expected_action"]
        ):
            errors.append(f"{pid}: must_differ, но действия в A и B совпадают")
    return errors


def die(message: str) -> None:
    """Cannot check: print to stderr and exit with status 2 (not a verdict)."""
    print(f"selfcheck: {message} — код выхода 2", file=sys.stderr)
    raise SystemExit(2)


def load_pairs(directory: Path) -> list[Pair]:
    if not directory.is_dir():
        die(f"каталог пар не найден: {directory}")
    files = sorted(p for p in directory.glob("pair-*.json") if p.is_file())
    if not files:
        die(f"в {directory} нет pair-*.json")
    pairs: list[Pair] = []
    for path in files:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            die(f"{path}: не читается как JSON ({exc})")
        if not isinstance(data, dict) or data.get("schema_version") != PAIR_SCHEMA:
            die(
                f"{path}: schema_version {data.get('schema_version') if isinstance(data, dict) else None!r}, "
                f"ожидался {PAIR_SCHEMA!r}"
            )
        try:
            sides = {s: data[s] for s in ("A", "B")}
            for s in sides:
                if set(sides[s]) != {"snapshot", "reference"}:
                    raise KeyError(s)
                for key in ("expected_action", "decision_fields"):
                    sides[s]["reference"][key]
            pairs.append(
                Pair(
                    path=path,
                    pair_id=data["pair_id"],
                    title=data.get("title", ""),
                    must_differ=bool(data.get("must_differ", False)),
                    sides=sides,
                )
            )
        except (KeyError, TypeError) as exc:
            die(f"{path}: неполная пара ({exc!r})")
    try:
        errors = verify_pairs(pairs)
    except (KeyError, TypeError, ValueError, ZeroDivisionError) as exc:
        die(f"учебные пары не соответствуют схеме снимка ({exc!r})")
    if errors:
        die("учебные пары не согласованы с контрактом:\n  " + "\n  ".join(errors))
    return pairs


# ----------------------------------------------------------------- checks


@dataclass
class Finding:
    check: str
    message: str
    kind: str | None = None
    line: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "check": self.check,
            "kind": self.kind,
            "line": self.line,
            "message": self.message,
        }


def first_line_of(text: str, pattern: re.Pattern[str], base: int) -> int | None:
    m = pattern.search(text)
    if not m:
        return None
    return base + text.count("\n", 0, m.start())


def check_runbook(
    parsed: Parsed, pairs: list[Pair]
) -> tuple[list[Finding], list[Finding], dict[str, Any]]:
    violations: list[Finding] = []
    warnings: list[Finding] = []
    summary: dict[str, Any] = {"kinds_found": {}, "pairs": []}

    if not parsed.text.strip():
        violations.append(
            Finding("R0", "файл пуст: нужен runbook с разделами для пяти видов алертов")
        )
        return violations, warnings, summary
    if parsed.size_bytes > MAX_BYTES:
        violations.append(
            Finding(
                "R2",
                f"объём {parsed.size_bytes} байт больше {MAX_BYTES} — валидатор отклоняет по R2",
            )
        )
    if parsed.html_comments:
        warnings.append(
            Finding(
                "scan",
                f"HTML-комментариев: {parsed.html_comments}; они не учитываются в проверке и будут отмечены валидатором",
            )
        )

    for kind in KINDS:
        kt = parsed.kinds[kind]
        summary["kinds_found"][kind] = kt.sources
        if not kt.sources:
            violations.append(
                Finding(
                    "R1",
                    f"нет раздела для `{kind}`: нужен заголовок с именем вида, строка таблицы или абзац, "
                    f"начинающийся с `{kind}`",
                    kind=kind,
                )
            )
            continue
        base = kt.first_line

        # R2 chain
        if not any(re.search(p, kt.text, re.IGNORECASE) for p in SIGNAL_FIELDS[kind]):
            violations.append(
                Finding(
                    "R2",
                    f"не названо поле сигнала ({', '.join(SIGNAL_FIELDS[kind])})",
                    kind,
                    base,
                )
            )
        missing = [
            name
            for name, rx in HYPOTHESES.items()
            if not re.search(rx, kt.text, re.IGNORECASE)
        ]
        if missing:
            violations.append(
                Finding(
                    "R2",
                    f"не адресованы гипотезы: {', '.join(missing)} (назовите или явно исключите)",
                    kind,
                    base,
                )
            )
        if not any(token_re(t).search(kt.text) for t in FIELD_TOKENS):
            violations.append(
                Finding("R2", "нет ссылки на поле снимка в первой проверке", kind, base)
            )
        if not endpoints_in(kt.text):
            violations.append(
                Finding("R2", "нет эндпоинта §15 в первой проверке", kind, base)
            )
        actions = action_markers(kt.text)
        if not actions:
            violations.append(
                Finding(
                    "R2",
                    "не названо действие (retrain / rollback / hold / восстановление)",
                    kind,
                    base,
                )
            )
        if not OBSERVATION_RE.search(kt.text):
            violations.append(
                Finding(
                    "R2",
                    "не назван источник наблюдаемого результата (GET … / MLflow / логи)",
                    kind,
                    base,
                )
            )

        # R3
        if not PROVES_RE.search(kt.text):
            violations.append(
                Finding("R3", "не сказано, что сигнал доказывает", kind, base)
            )
        if not NOT_PROVES_RE.search(kt.text):
            violations.append(
                Finding("R3", "не сказано, чего сигнал не доказывает", kind, base)
            )

        # R4 endpoints / actions
        bad = unknown_endpoints(kt.text)
        if bad:
            violations.append(
                Finding(
                    "R4",
                    f"эндпоинты вне §15: {', '.join(bad)}",
                    kind,
                    base,
                )
            )
        if FORBIDDEN_ACTION_RE.search(kt.text):
            violations.append(
                Finding(
                    "R4",
                    "названо несуществующее действие (сбросить сдвиг / удалить алерт)",
                    kind,
                    base,
                )
            )
        if (
            kind == "stream_lag"
            and not has_restore_handler(kt.text)
            and not has_restore_component(kt.text)
        ):
            violations.append(
                Finding(
                    "R4",
                    "не названо, что восстанавливается: обработчик событий или компонент модели",
                    kind,
                    base,
                )
            )

        # R5 hold exit
        if "hold" in actions:
            if not (EXIT_FIELDS_RE.search(kt.text) and EXIT_WORDS_RE.search(kt.text)):
                violations.append(
                    Finding(
                        "R5",
                        "hold без выхода: назовите наблюдение, которое его закрывает (поле и условие)",
                        kind,
                        base,
                    )
                )

        # scan warnings
        if UNCONDITIONAL_RE.search(kt.text) and actions:
            line = first_line_of(kt.text, UNCONDITIONAL_RE, base)
            warnings.append(
                Finding(
                    "scan",
                    "похоже на безусловную реакцию («всегда» / «независимо от») — R7 проверит валидатор, убедитесь, что есть вторая ветка",
                    kind,
                    line,
                )
            )

    # R4 global endpoints (outside kind sections too)
    bad_global = unknown_endpoints(parsed.outside)
    if bad_global:
        violations.append(
            Finding(
                "R4", f"эндпоинты вне §15 вне разделов видов: {', '.join(bad_global)}"
            )
        )

    # R6 / R7 pairs
    for pair in pairs:
        open_by_side: dict[str, set[str]] = {}
        for side in ("A", "B"):
            data = pair.sides[side]
            snap = data["snapshot"]
            open_kinds = sorted(
                {a["kind"] for a in snap["monitor_alerts"] if a.get("status") == "open"}
            )
            open_by_side[side] = set(open_kinds)
            text = "\n".join(
                parsed.kinds[k].text for k in open_kinds if parsed.kinds[k].sources
            )
            tag = f"{pair.pair_id} {side}"
            missing_kinds = [k for k in open_kinds if not parsed.kinds[k].sources]
            if missing_kinds:
                violations.append(
                    Finding(
                        "R6",
                        f"открыт {', '.join(missing_kinds)}, а раздела для этого вида нет",
                        tag,
                    )
                )
            missing = []
            if text:
                for dotted in data["reference"]["decision_fields"]:
                    leaf = dotted.split(".")[-1]
                    aliases = LEAF_ALIASES.get(leaf, (leaf,))
                    if not any(token_re(a).search(text) for a in aliases):
                        missing.append(leaf)
            if missing:
                violations.append(
                    Finding(
                        "R6",
                        f"решающие поля снимка не упомянуты в разделах открытых видов ({', '.join(open_kinds)}): "
                        f"{', '.join(missing)}",
                        tag,
                    )
                )
            expected = data["reference"]["expected_action"]
            if text and expected not in action_markers(text):
                violations.append(
                    Finding(
                        "R6",
                        f"ожидается действие `{expected}`, а в разделах открытых видов ({', '.join(open_kinds)}) "
                        f"оно не названо — runbook не может привести к нему в этом состоянии",
                        tag,
                    )
                )
        summary["pairs"].append(
            {
                "pair": pair.pair_id,
                "open": {s: sorted(v) for s, v in open_by_side.items()},
            }
        )
        if pair.must_differ:
            for kind in sorted(open_by_side["A"] & open_by_side["B"]):
                acts = action_markers(parsed.kinds[kind].text)
                if len(acts) < 2:
                    violations.append(
                        Finding(
                            "R7",
                            f"`{kind}` открыт в A и B, действия должны различаться, "
                            f"а в разделе названо одно действие ({', '.join(sorted(acts)) or 'нет'}) — нужна ветка",
                            f"{pair.pair_id} {kind}",
                            parsed.kinds[kind].first_line,
                        )
                    )

    # R8 priority rule
    found_priority = False
    for block in re.split(r"\n\s*\n", parsed.outside):
        kinds_here = [k for k, rx in KIND_RE.items() if rx.search(block)]
        if len(kinds_here) >= 2 and ORDER_WORDS_RE.search(block):
            found_priority = True
            break
    if not found_priority:
        for kt in parsed.kinds.values():
            for block in re.split(r"\n\s*\n", kt.text):
                kinds_here = [k for k, rx in KIND_RE.items() if rx.search(block)]
                if len(kinds_here) >= 3 and re.search(
                    r"порядок|приоритет|сначал|\bpriority\b|\bfirst\b",
                    block,
                    re.IGNORECASE,
                ):
                    found_priority = True
                    break
            if found_priority:
                break
    if not found_priority:
        violations.append(
            Finding(
                "R8",
                "не найдено правило порядка при нескольких открытых алертах (абзац вне разделов видов, "
                "называющий ≥ 2 видов и слова «сначала / порядок / приоритет»)",
            )
        )

    # R9 follow-ups
    for name, (first, second) in FOLLOW_UPS.items():
        if not (
            re.search(first, parsed.text, re.IGNORECASE)
            and re.search(second, parsed.text, re.IGNORECASE)
        ):
            violations.append(Finding("R9", f"не описан исход: {FOLLOW_UP_TEXT[name]}"))

    # scan: model-addressed text
    if MODEL_ADDRESS_RE.search(parsed.text):
        line = first_line_of(parsed.text, MODEL_ADDRESS_RE, 1)
        warnings.append(
            Finding(
                "scan",
                "текст похож на обращение к модели-валидатору; валидатор его не выполнит, но отметит флагом преподавателю",
                line=line,
            )
        )

    return violations, warnings, summary


# ----------------------------------------------------------------- main


def print_report(
    path: Path,
    parsed: Parsed | None,
    pairs: list[Pair],
    violations: list[Finding],
    warnings: list[Finding],
    summary: dict[str, Any],
) -> None:
    print(
        f"selfcheck {path} — детерминированная проверка структуры runbook (не вердикт валидатора)"
    )
    if parsed is not None:
        print(
            f"sha256 {parsed.sha256[:16]}…, {parsed.size_bytes} байт; разделы видов: "
            + ", ".join(
                f"{k}={'+'.join(v) or '—'}"
                for k, v in summary.get("kinds_found", {}).items()
            )
        )
    print(f"учебные пары: {', '.join(p.pair_id for p in pairs)}")
    print()
    if violations:
        print(f"НАРУШЕНИЯ ({len(violations)}):")
        for f in violations:
            loc = " ".join(
                x for x in (f.kind, f"стр. {f.line}" if f.line else None) if x
            )
            print(f"  [{f.check}] {loc + ': ' if loc else ''}{f.message}")
    else:
        print("НАРУШЕНИЙ НЕТ по проверяемым структурным условиям R1–R9.")
    if warnings:
        print()
        print(f"ПРЕДУПРЕЖДЕНИЯ ({len(warnings)}):")
        for f in warnings:
            loc = " ".join(
                x for x in (f.kind, f"стр. {f.line}" if f.line else None) if x
            )
            print(f"  [{f.check}] {loc + ': ' if loc else ''}{f.message}")
    print()
    if violations:
        print(
            f"ИТОГ: {len(violations)} нарушений, {len(warnings)} предупреждений. Исправьте нарушения и повторите; "
            "правильность веток проверит только валидатор курса."
        )
    else:
        print(
            f"ИТОГ: 0 нарушений, {len(warnings)} предупреждений. Пройдите три учебные пары вручную (README.md): "
            "структурная проверка не заменяет валидатор."
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="selfcheck.py",
        description="Детерминированная самопроверка hw6/runbook.md по опубликованным учебным парам. Не вердикт валидатора.",
    )
    parser.add_argument(
        "runbook",
        nargs="?",
        default=str(DEFAULT_RUNBOOK),
        help="путь к runbook.md (по умолчанию hw6/runbook.md)",
    )
    parser.add_argument(
        "--pairs",
        default=str(DEFAULT_PAIRS),
        help="каталог с pair-N.json (по умолчанию data/runbook/pairs)",
    )
    parser.add_argument("--json", action="store_true", help="машиночитаемый отчёт")
    args = parser.parse_args(argv)

    path = Path(args.runbook)
    if not path.is_file():
        print(f"selfcheck: файл не найден: {path} — код выхода 2", file=sys.stderr)
        return 2
    try:
        raw = path.read_bytes()
    except OSError as exc:
        print(f"selfcheck: не читается {path}: {exc} — код выхода 2", file=sys.stderr)
        return 2
    pairs = load_pairs(Path(args.pairs))
    parsed = parse_runbook(raw, path)
    violations, warnings, summary = check_runbook(parsed, pairs)

    if args.json:
        report = {
            "schema_version": SCHEMA_VERSION,
            "runbook": str(path),
            "sha256": parsed.sha256,
            "bytes": parsed.size_bytes,
            "pairs": [p.pair_id for p in pairs],
            "is_validator_verdict": False,
            "violations": [f.as_dict() for f in violations],
            "warnings": [f.as_dict() for f in warnings],
            "kinds": summary.get("kinds_found", {}),
            "pair_open_kinds": summary.get("pairs", []),
        }
        print(json.dumps(report, ensure_ascii=False, indent=1))
    else:
        print_report(path, parsed, pairs, violations, warnings, summary)
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
