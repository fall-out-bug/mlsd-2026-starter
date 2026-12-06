#!/usr/bin/env python3
"""Определения открытых сценариев HW6 (вызывается из ``build_data.py``).

Сценарии сгруппированы по классам проверки (TECHNICAL.md §17): спрос (D),
повторы и конфликты (P), время и закрытие (H), зрелость (M), качество (Q),
сдвиг (S), переобучение (T), допуск (E), свой кандидат (V), политика запуска
(R), отключённое переобучение, граница пакета, откат (B), точки остановки,
недоступность модели, наблюдаемость (G), прокси. Ожидания считаются миром
``scenarios.World`` по ходу сборки.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import build_data as bd
from scenarios import (
    FIXTURE,
    STUDENT_MODEL,
    admission,
    OBSERVED_FROM,
    SLICE_AIRPORTS,
    SLICE_EMPTY,
    SLICE_MULTI,
    SLICE_SECOND,
    SLICE_SINGLE,
    SLICE_SMALL,
    SUITABLE,
    UNSUITABLE,
    WEEK,
    ZONES_AIRPORTS,
    ZONES_MULTI,
    ZONE_SECOND,
    ZONE_SINGLE,
    Scenario,
    World,
    _iso,
)

D = date.fromisoformat


class Ctx:
    def __init__(
        self,
        names: list[str],
        slices: dict[str, Any],
        fitted: dict[str, dict[str, float]],
        policy: dict[str, Any],
        history: list[dict[str, Any]],
        validation: dict[str, Any],
        band: dict[str, Any],
        mae_validation: dict[str, float],
    ) -> None:
        self.names = names
        self.zones_of = {name: list(slices["slices"][name]) for name in names}
        self.weights = {
            FIXTURE: fitted["fixture"],
            SUITABLE: fitted["suitable"],
            UNSUITABLE: fitted["unsuitable"],
        }
        self.policy = policy
        self.history = history
        self.validation = validation
        self.band = band
        self.mae_validation = mae_validation

    def world(self, policy: dict[str, Any] | None = None) -> World:
        return World(
            self.names, self.zones_of, self.weights, dict(policy or self.policy)
        )

    def scenario(
        self,
        name: str,
        klass: str,
        description: str,
        question: str,
        world: World | None = None,
        **input_dates: str,
    ) -> Scenario:
        sc = Scenario(
            name, klass, description, question, world or self.world(), input_dates
        )
        sc.ctx = self
        return sc


def feed_history(
    sc: Scenario,
    ctx: Ctx,
    start: str,
    end: str,
    scale: int = 1,
    source: str = "data/history/events.jsonl.gz",
) -> None:
    """``feed_corpus.sh --from START --to END [--scale K]``: события реальной
    истории с ``START ≤ date < END`` попадают в мир (и в ожидания)."""
    sc.step("feed", source=source, **{"from": start, "to": end, "scale": scale})
    first, last = D(start), D(end)
    for event in ctx.history:
        day = D(event["date"])
        if first <= day < last:
            payload = dict(event)
            if scale != 1:
                payload["trip_count"] = event["trip_count"] * scale
            assert sc.world.apply_event(payload) == "accepted", payload


def activate_fixture(sc: Scenario, activation_id: str = "a-fixture-1") -> None:
    """Установка курсовой фикстуры без evaluation_id (роль fixture, §2.8)."""
    sc.activate(FIXTURE[0], FIXTURE[1], activation_id)


def install_candidates(sc: Scenario) -> None:
    sc.install_candidates()
    index = sc.step(
        "expect_components",
        versions={FIXTURE[0]: [FIXTURE[1]], SUITABLE[0]: [SUITABLE[1], UNSUITABLE[1]]},
    )
    sc.expect(
        index,
        components={
            FIXTURE[0]: [FIXTURE[1]],
            SUITABLE[0]: [SUITABLE[1], UNSUITABLE[1]],
        },
    )


def evaluate(
    sc: Scenario,
    evaluation_id: str,
    version: tuple[str, str],
    *,
    delta: float | None = None,
    status: int = 200,
    code: str | None = None,
) -> dict[str, Any]:
    """``POST /admin/evaluate`` курсного кандидата против фикстуры; ожидание —
    по правилу §11 на числах локального validation.json."""
    body: dict[str, Any] = {
        "model_name": version[0],
        "candidate_version": version[1],
        "evaluation_id": evaluation_id,
    }
    index = sc.step("evaluate", body=body, status=status, code=code)
    if status != 200:
        sc.expect(index, status=status, code=code)
        return {}
    delta_value = float(sc.world.policy["delta"]) if delta is None else delta
    mae_candidate = mae_of(sc, version)
    mae_active = mae_of(sc, FIXTURE)
    decision, reason = admission(mae_candidate, mae_active, delta_value)
    answer = {
        "evaluation_id": evaluation_id,
        "model_name": version[0],
        "candidate_version": version[1],
        "active_model_name": FIXTURE[0],
        "active_version": FIXTURE[1],
        "decision": decision,
        "mae_candidate": mae_candidate,
        "mae_active": mae_active,
        "delta": delta_value,
        "reason": reason,
    }
    sc.steps[index]["decision"] = decision
    sc.expect(index, status=200, **answer)
    sc.world.last_evaluation = answer
    return answer


def mae_of(sc: Scenario, version: tuple[str, str]) -> float:
    """MAE версии на локальном validation.json (курсные кандидаты детерминированы)."""
    vectors = [record["features"] for record in sc.ctx.validation["records"]]
    facts = [float(record["fact"]) for record in sc.ctx.validation["records"]]
    return bd.mae(sc.world.weights[version], vectors, facts)


# ---------------------------------------------------------------------------
# D1 — недельный спрос
# ---------------------------------------------------------------------------


def demand(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "demand",
        "правильный недельный спрос (D1)",
        "Спрос среза за неделю — точная сумма trip_count его зон с date в [week, week+7): несколько зон в одном срезе, законный ноль, пограничные дни (воскресенье/понедельник), события с датой позже now, пустой срез → 0. Всё наблюдается через GET /facts до и после закрытия.",
        "Событие датировано воскресеньем, другое — понедельником. В какие недели попадёт каждое и что изменит закрытие истории?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    sc.note(
        "Чистая среда: now = closed_until = 2015-01-05 (request.json). Модель не нужна: /facts не вызывает компонент."
    )
    sc.time("2015-01-19", "2015-01-05")
    sc.event("e-d1", ZONE_SINGLE, "2015-01-05", 100, "accepted")
    sc.event("e-d2", ZONE_SINGLE, "2015-01-11", 70, "accepted")
    sc.event("e-d3", ZONE_SINGLE, "2015-01-12", 40, "accepted")
    sc.event("e-d4", ZONE_SINGLE, "2015-01-06", 0, "accepted")
    for i, zone in enumerate(ZONES_MULTI):
        sc.event(f"e-dm-{i}", zone, "2015-01-07", 10, "accepted")
    sc.event("e-da-1", 1, "2015-01-13", 1000, "accepted")
    sc.event("e-da-2", 132, "2015-01-14", 2000, "accepted")
    sc.event("e-da-3", 138, "2015-01-15", 3000, "accepted")
    sc.event("e-ds", ctx.zones_of[SLICE_SMALL][0], "2015-01-21", 5, "accepted")
    sc.event("e-d5", ZONE_SINGLE, "2015-02-08", 30, "accepted")
    sc.event("e-d6", ZONE_SINGLE, "2015-02-09", 50, "accepted")
    sc.event(
        "e-d7", ZONE_SINGLE, "2015-02-20", 25, "accepted"
    )  # date > now: принимается
    sc.wait_boundary()
    sc.expect_status(
        received_total=15,
        attributed_new=15,
        invalid_events=0,
        conflicts=0,
        closed_past_rejected=0,
        duplicates=0,
    )
    # До закрытия: неделя 2015-02-02 завершена по now, но история не закрыта.
    sc.time("2015-02-09", "2015-02-02")
    sc.expect_facts(SLICE_SINGLE, "2015-01-05", demand=170, matured=True, label=170)
    sc.expect_facts(SLICE_SINGLE, "2015-01-12", demand=40, matured=True, label=40)
    sc.expect_facts(SLICE_MULTI, "2015-01-05", demand=40, matured=True, label=40)
    sc.expect_facts(SLICE_AIRPORTS, "2015-01-12", demand=6000, matured=True, label=6000)
    sc.expect_facts(SLICE_SMALL, "2015-01-19", demand=5, matured=True, label=5)
    sc.expect_facts(SLICE_EMPTY, "2015-01-05", demand=0, matured=True, label=0)
    sc.expect_facts(SLICE_SINGLE, "2015-02-02", demand=30, matured=False, label=None)
    sc.expect_facts(SLICE_SINGLE, "2015-02-09", demand=50, matured=False, label=None)
    sc.expect_facts(SLICE_SINGLE, "2015-02-16", demand=25, matured=False, label=None)
    sc.expect_http(
        "GET", "/facts?slice=Zone%20999&week=2015-01-05", 400, "invalid_request"
    )
    sc.expect_http(
        "GET",
        f"/facts?slice={SLICE_SINGLE.replace(' ', '%20').replace('/', '%2F').replace(':', '%3A')}&week=2015-01-07",
        400,
        "invalid_request",
    )
    sc.time("2015-02-23", "2015-02-23")
    sc.expect_facts(SLICE_SINGLE, "2015-02-02", demand=30, matured=True, label=30)
    sc.expect_facts(SLICE_SINGLE, "2015-02-09", demand=50, matured=True, label=50)
    sc.expect_facts(SLICE_SINGLE, "2015-02-16", demand=25, matured=True, label=25)
    sc.note(
        "Пограничные дни: 2015-02-08 (воскресенье) — в неделю 2015-02-02, 2015-02-09 (понедельник) — уже в следующую. Событие с датой 2015-02-20 > now = 2015-01-19 при подаче было принято и вошло в спрос своей недели по дню события."
    )
    return sc


# ---------------------------------------------------------------------------
# P1–P4 — повторы, конфликты, невалидные события
# ---------------------------------------------------------------------------


def identity(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "identity",
        "защита от повторов и конфликты (P1–P4)",
        "Идентичность событий: повторная доставка (duplicate), то же содержимое с новым event_id (принимается, спрос не растёт), конфликт event_id и конфликт суточной пары, восемь форм invalid_event, исправленный повтор после отказа, порядок «закрытие раньше конфликта пары». Затем задания: повтор, конфликт, invalid_request, 404.",
        "Одна и та же суточная запись пришла дважды с разными event_id и одним trip_count, затем — с другим. Что произойдёт со спросом недели и с счётчиками в каждом случае?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    sc.time("2015-01-19", "2015-01-05")
    sc.event("e-100", ZONE_SINGLE, "2015-01-06", 100, "accepted")
    sc.wait_boundary()
    sc.expect_status(received_total=1, attributed_new=1, duplicates=0, conflicts=0)
    sc.event("e-100", ZONE_SINGLE, "2015-01-06", 100, "duplicate")
    sc.event("e-101", ZONE_SINGLE, "2015-01-06", 100, "accepted")
    sc.wait_boundary()
    sc.expect_status(received_total=3, attributed_new=2, duplicates=1, conflicts=0)
    sc.expect_facts(SLICE_SINGLE, "2015-01-05", demand=100)
    sc.event("e-100", ZONE_SINGLE, "2015-01-06", 101, "conflict")
    sc.wait_boundary()
    index = sc.step(
        "expect_rejections",
        index=0,
        kind="event",
        reason="conflict",
        event_id="e-100",
        detail="event_id",
    )
    sc.expect(
        index, kind="event", reason="conflict", event_id="e-100", detail="event_id"
    )
    sc.expect_status(received_total=4, attributed_new=2, duplicates=1, conflicts=1)
    sc.event("e-102", ZONE_SINGLE, "2015-01-06", 101, "conflict")
    sc.wait_boundary()
    index = sc.step(
        "expect_rejections",
        index=0,
        kind="event",
        reason="conflict",
        event_id="e-102",
        detail="daily_pair",
    )
    sc.expect(
        index, kind="event", reason="conflict", event_id="e-102", detail="daily_pair"
    )
    sc.expect_facts(SLICE_SINGLE, "2015-01-05", demand=100)
    sc.note(
        "Восемь форм invalid_event: нет поля, лишнее поле, тип zone_id, неизвестная зона, отрицательный trip_count, неверная дата, дробный trip_count, числовой event_id."
    )
    invalid = [
        {"event_id": "e-200", "zone_id": ZONE_SINGLE, "date": "2015-01-06"},
        {
            "event_id": "e-201",
            "zone_id": ZONE_SINGLE,
            "date": "2015-01-06",
            "trip_count": 1,
            "note": "x",
        },
        {"event_id": "e-202", "zone_id": "237", "date": "2015-01-06", "trip_count": 1},
        {"event_id": "e-203", "zone_id": 999, "date": "2015-01-06", "trip_count": 1},
        {
            "event_id": "e-204",
            "zone_id": ZONE_SINGLE,
            "date": "2015-01-06",
            "trip_count": -1,
        },
        {
            "event_id": "e-205",
            "zone_id": ZONE_SINGLE,
            "date": "2015-13-01",
            "trip_count": 1,
        },
        {
            "event_id": "e-206",
            "zone_id": ZONE_SINGLE,
            "date": "2015-01-06",
            "trip_count": 1.5,
        },
        {
            "event_id": 123,
            "zone_id": ZONE_SINGLE,
            "date": "2015-01-06",
            "trip_count": 1,
        },
    ]
    for payload in invalid:
        sc.event_raw(payload, "invalid_event")
    sc.wait_boundary()
    sc.expect_status(received_total=13, invalid_events=8)
    sc.event_raw(invalid[1], "invalid_event")
    sc.wait_boundary()
    sc.expect_status(received_total=14, invalid_events=9)
    sc.event("e-200", ZONE_SECOND, "2015-01-07", 7, "accepted")
    sc.wait_boundary()
    sc.expect_status(received_total=15, invalid_events=9, attributed_new=3)
    sc.note(
        "Закрытие раньше конфликта пары: после closed_until = 2015-01-13 новый event_id с датой 2015-01-06 и другим trip_count даёт closed_past, а не daily_pair."
    )
    sc.time("2015-01-19", "2015-01-13")
    sc.event("e-105", ZONE_SINGLE, "2015-01-06", 999, "closed_past")
    sc.event("e-103", ZONE_SECOND, "2015-01-02", 5, "closed_past")
    sc.event("e-103", ZONE_SECOND, "2015-01-02", 5, "closed_past")
    sc.event("e-104", ZONE_SECOND, "2015-01-02", 6, "closed_past")
    sc.wait_boundary()
    sc.expect_status(received_total=19, closed_past_rejected=4, conflicts=2)
    sc.event("e-106", ZONE_SINGLE, "2015-01-14", 100, "accepted")
    sc.wait_boundary()
    sc.expect_status(received_total=20, attributed_new=4)
    sc.request("r-id-1", SLICE_SINGLE, "2015-01-19")
    sc.wait_boundary(complete=["r-id-1"])
    sc.expect_forecast("r-id-1")
    sc.request("r-id-1", SLICE_SINGLE, "2015-01-19", outcome="replay")
    sc.wait_boundary()
    sc.expect_status(forecasts_written=1)
    sc.expect_forecast("r-id-1")
    sc.request("r-id-1", SLICE_SINGLE, "2015-01-26", outcome="conflict")
    sc.wait_boundary()
    sc.expect_status(requests_conflict=1, forecasts_written=1)
    sc.expect_forecast("r-id-1")
    sc.request("r-p2", SLICE_SINGLE, "2015-01-12", outcome="invalid_request")
    sc.request_raw({"request_id": "r-p3", "as_of": "2015-01-19"}, "invalid_request")
    sc.request("r-p4", SLICE_SINGLE, "2015-01-20", outcome="invalid_request")
    sc.request_raw(
        {"request_id": "r-p5", "slice": "Zone 999", "as_of": "2015-01-19"},
        "invalid_request",
    )
    sc.wait_boundary()
    sc.expect_status(requests_invalid=4, requests_conflict=1)
    index = sc.step(
        "expect_rejections",
        index=0,
        kind="request",
        reason="invalid_request",
        request_id="r-p5",
    )
    sc.expect(index, kind="request", reason="invalid_request", request_id="r-p5")
    sc.expect_http("GET", "/forecasts/r-unknown", 404, "forecast_not_found")
    sc.expect_alerts()
    sc.note(
        "event_conflict: курсор conflicts + requests_conflict ушёл вперёд (2 конфликта событий + 1 заданий) — при следующем GET /monitor/report открывается алерт warning."
    )
    sc.expect_report("drift.status")
    sc.world.evaluate()
    sc.expect_alerts(["event_conflict"])
    return sc


# ---------------------------------------------------------------------------
# H1–H3 — время, закрытие, опоздания
# ---------------------------------------------------------------------------


def closure(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "closure",
        "время, закрытие истории и опоздания (H1–H3)",
        "Опоздавшее событие (date < now, но ≥ closed_until) принимается и меняет только новые прогнозы; сохранённый прогноз неизменен. Закрытие необратимо: событие из закрытого прошлого отклоняется и повтором, и новым event_id. Монотонность времени: четыре нарушения → 400 invalid_request, время не меняется.",
        "Опоздавшее событие принято после того, как прогноз на эту неделю уже сохранён. Изменится ли сохранённый прогноз и что увидит новый запрос на ту же неделю?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    sc.event("e-c1", ZONE_SINGLE, "2015-01-06", 100, "accepted")
    sc.time("2015-01-12", "2015-01-05")
    sc.wait_boundary()
    sc.request("r-c1", SLICE_SINGLE, "2015-01-12")
    sc.wait_boundary(complete=["r-c1"])
    sc.expect_forecast("r-c1")
    sc.event("e-c2", ZONE_SINGLE, "2015-01-07", 50, "accepted")
    sc.wait_boundary()
    sc.expect_status(attributed_new=2, closed_past_rejected=0)
    sc.request("r-c2", SLICE_SINGLE, "2015-01-12")
    sc.wait_boundary(complete=["r-c2"])
    sc.expect_forecast("r-c2")
    sc.expect_forecast("r-c1")
    sc.steps[-1]["unchanged"] = True
    sc.expected[str(len(sc.steps) - 1)]["unchanged"] = True
    assert sc.world.saved["r-c1"]["value"] != sc.world.saved["r-c2"]["value"]
    sc.time("2015-01-12", "2015-01-12")
    sc.event("e-c3", ZONE_SINGLE, "2015-01-08", 7, "closed_past")
    sc.event("e-c3", ZONE_SINGLE, "2015-01-08", 7, "closed_past")
    sc.event("e-c4", ZONE_SINGLE, "2015-01-08", 7, "closed_past")
    sc.event("e-c5", ZONE_SINGLE, "2015-01-08", 8, "closed_past")
    sc.wait_boundary()
    sc.expect_status(closed_past_rejected=4, attributed_new=2, conflicts=0)
    sc.time_reject("2015-01-05", "2015-01-12", "now назад")
    sc.time_reject("2015-01-12", "2015-01-13", "closed_until > now")
    sc.time_reject("2018-01-05", "2018-01-05", "now > observed_until")
    sc.time_reject("2015-01-19", "2015-01-05", "closed_until назад")
    sc.expect_status(closed_past_rejected=4)
    sc.expect_model(model_name=FIXTURE[0], model_version=FIXTURE[1])
    sc.time("2015-01-20", "2015-01-12")
    sc.event("e-c6", ZONE_SINGLE, "2015-01-13", 11, "accepted")
    sc.event("e-c7", ZONE_SINGLE, "2015-01-19", 13, "accepted")
    sc.wait_boundary()
    sc.expect_status(attributed_new=4)
    sc.time("2015-01-20", "2015-01-20")
    sc.event("e-c8", ZONE_SINGLE, "2015-01-19", 13, "closed_past")
    sc.wait_boundary()
    sc.expect_status(closed_past_rejected=5)
    sc.expect_facts(SLICE_SINGLE, "2015-01-12", demand=11, matured=True, label=11)
    sc.expect_facts(SLICE_SINGLE, "2015-01-19", demand=13, matured=False, label=None)
    sc.expect_facts(SLICE_SINGLE, "2015-01-05", demand=150, matured=True, label=150)
    return sc


# ---------------------------------------------------------------------------
# M1–M2 — зрелость меток
# ---------------------------------------------------------------------------


def maturity(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "maturity",
        "зрелость периода (M1–M2)",
        "Неделя завершена по now, но история не закрыта: label = null, прогноз исключён из оценки (n = 0, MAE = null, not_assessed). Позднее суточное событие меняет спрос, но не сохранённый прогноз. После закрытия метка равна сумме trip_count; пустой срез → 0.",
        "now уже past as_of + 7, а closed_until отстаёт. Что покажут /facts и quality и почему одного условия по now недостаточно?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    sc.event("e-m0", ZONE_SINGLE, "2015-01-06", 100, "accepted")
    sc.time("2015-01-12", "2015-01-05")
    sc.wait_boundary()
    sc.request("r-m1", SLICE_SINGLE, "2015-01-12")
    sc.request("r-m2", SLICE_AIRPORTS, "2015-01-12")
    sc.wait_boundary(complete=["r-m1", "r-m2"])
    sc.expect_forecast("r-m1")
    sc.expect_forecast("r-m2")
    sc.time("2015-01-19", "2015-01-12")
    sc.expect_facts(SLICE_SINGLE, "2015-01-12", demand=0, matured=False, label=None)
    sc.expect_report("labels", "quality.by_version")
    sc.expect_alerts()
    sc.event("e-m1", ZONE_SINGLE, "2015-01-13", 300, "accepted")
    sc.wait_boundary()
    sc.expect_facts(SLICE_SINGLE, "2015-01-12", demand=300, matured=False, label=None)
    sc.expect_forecast("r-m1")
    sc.time("2015-01-19", "2015-01-19")
    sc.expect_facts(SLICE_SINGLE, "2015-01-12", demand=300, matured=True, label=300)
    sc.expect_facts(SLICE_AIRPORTS, "2015-01-12", demand=0, matured=True, label=0)
    sc.expect_report("labels", "quality.by_version")
    sc.expect_alerts()
    return sc


# ---------------------------------------------------------------------------
# Реальная история: обслуживание фикстуры и онлайн-качество
# ---------------------------------------------------------------------------


def corpus_fixture(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "corpus_fixture",
        "обслуживание курсовой фикстуры на реальной истории (serve, §2.7)",
        "Открытая история подаётся в поток (feed_corpus.sh), устанавливается курсовая фикстура, пакет из 43 заданий на неделю 2016-09-26. Значения — ответ фикстуры на курсовых признаках этой недели (те же векторы, что в validation.json): сверка показывает, что система считает курсовую схему признаков по тем же определениям. Затем неделя закрывается реальными событиями: онлайн-MAE считается по фактам из потока, а не по validation.json.",
        "Значения фикстуры совпали с expected.json только после полной подачи истории до as_of. Что именно проверяет эта сверка и почему онлайн-MAE здесь не равен mae_active из evaluate?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    feed_history(sc, ctx, "2015-01-05", "2016-09-26")
    sc.wait_boundary()
    sc.expect_status(
        attributed_new=166950,
        received_total=166950,
        invalid_events=0,
        conflicts=0,
        closed_past_rejected=0,
        duplicates=0,
    )
    sc.time("2016-09-26", "2016-09-26")
    install_candidates(sc)
    activate_fixture(sc)
    sc.batch_all("b-fx", "r-fx", "2016-09-26")
    sc.expect_values("r-fx", 43, FIXTURE)
    for i, record in enumerate(ctx.validation["records"][:43]):
        expected = bd.predict(ctx.weights[FIXTURE], record["features"])
        assert abs(expected - sc.world.saved[f"r-fx-{i}"]["value"]) < 1e-9, i
    sc.expect_report("labels", "quality.by_version.course-fixture.1")
    sc.expect_alerts()
    feed_history(sc, ctx, "2016-09-26", "2016-10-03")
    sc.wait_boundary()
    sc.time("2016-10-05", "2016-10-05")
    sc.expect_report("labels", "quality.by_version.course-fixture.1")
    mae_online = sc.world.quality()["by_version"]["course-fixture"]["1"]["mae"]
    sc.note(
        "Онлайн-MAE фикстуры по реальным фактам недели 2016-09-26: "
        f"{mae_online:.3f}; mae_active той же фикстуры на validation.json (факты со сдвигом): "
        f"{ctx.mae_validation['fixture']:.3f}. Разные числа по построению: validate читает файл допуска, монитор — события потока."
    )
    return sc


# ---------------------------------------------------------------------------
# Q1 — качество по сохранённым прогнозам, две версии
# ---------------------------------------------------------------------------


def quality(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "quality",
        "качество по сохранённым прогнозам, две версии (Q1)",
        "Неделя A обслужена фикстурой, неделя B — подходящим кандидатом, активированным по evaluation_id. Факты обеих недель собираются из сохранённых значений (demand = round(value) + ошибка): MAE каждой версии известен точно и считается по сохранённым value и версии на момент записи. До закрытия меток — not_assessed и null, не ноль.",
        "Смена версии произошла между двумя неделями. По каким value и каким версиям посчитается MAE каждой недели и что покажет отчёт до закрытия меток?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    feed_history(sc, ctx, "2015-01-05", "2016-09-26")
    sc.wait_boundary()
    sc.time("2016-09-26", "2016-09-26")
    install_candidates(sc)
    activate_fixture(sc)
    sc.batch_all("b-q1", "r-q1", "2016-09-26")
    sc.expect_values("r-q1", 43, FIXTURE)
    sc.craft_week("r-q1", "2016-09-26", 5000)
    sc.wait_boundary()
    evaluate(sc, "ev-q1", SUITABLE)
    sc.activate(SUITABLE[0], SUITABLE[1], "a-q2", evaluation_id="ev-q1")
    sc.time("2016-10-03", "2016-09-26")
    sc.batch_all("b-q2", "r-q2", "2016-10-03")
    sc.expect_values("r-q2", 43, SUITABLE)
    sc.expect_report("labels", "quality.by_version", "forecasts.total")
    sc.expect_alerts()
    sc.craft_week("r-q2", "2016-10-03", 1000)
    sc.wait_boundary()
    sc.time("2016-10-10", "2016-10-10")
    sc.expect_report("labels", "quality.by_version", "forecasts")
    sc.expect_alerts()
    return sc


# ---------------------------------------------------------------------------
# S1 — сдвиг входов
# ---------------------------------------------------------------------------


def drift(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "drift",
        "сигнал сдвига и заморозка эталона (S1)",
        "Эталон — 43 среза × полные недели [2016-06-03, 2016-09-01), текущее окно — 90 дней до now. До заморозки (closed_until < 2016-09-01) статус ok и алерта нет. Затем известное изменение: восемь недель после начала заморозки (2016-09-05 … 2016-10-24) подаются с учетверённым trip_count (feed_corpus.sh --scale 4) — доли расходятся, statistic ≥ 0.20. Алерт появляется только когда все недели текущего окна закрыты.",
        "Statistic уже больше порога, а алерта drift всё ещё нет. Какое условие не выполнено и что покажет статус?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        reference_until="2016-09-01",
    )
    sc.reset()
    feed_history(sc, ctx, "2015-01-05", "2016-09-05")
    sc.wait_boundary()
    sc.time("2016-09-05", "2016-08-29")
    sc.expect_report(
        "drift.status",
        "drift.statistic",
        "drift.reference.n",
        "drift.current.n",
        "drift.reference.frozen",
        "drift.reference.bins",
        "drift.current.bins",
    )
    sc.expect_alerts()
    sc.note(
        "Известное изменение: восемь недель после начала заморозки (2016-09-05 … 2016-10-24) подаются с учетверённым trip_count: feed_corpus.sh --from 2016-09-05 --to 2016-10-31 --scale 4."
    )
    feed_history(sc, ctx, "2016-09-05", "2016-10-31", scale=4)
    sc.wait_boundary()
    sc.time("2016-10-31", "2016-10-27")
    preliminary = sc.world.drift()
    assert (
        preliminary["statistic"] >= 0.20
        and preliminary["status"] == "ok"
        and not preliminary["window_closed"]
    ), preliminary
    sc.expect_report(
        "drift.status",
        "drift.statistic",
        "drift.reference.frozen",
        "drift.current.n",
        "drift.current.bins",
    )
    sc.expect_alerts()
    sc.time("2016-10-31", "2016-10-31")
    final = sc.world.drift()
    assert final["status"] == "drift" and final["window_closed"]
    assert abs(final["statistic"] - preliminary["statistic"]) < 1e-12
    sc.expect_report("drift.status", "drift.statistic", "drift.reference.frozen")
    sc.expect_alerts(["drift"])
    sc.note(
        "Контрпример «сдвиг ≠ потеря качества»: алерт drift critical открыт, но зрелых меток нет (quality — not_assessed): сдвиг долей фактического спроса не доказывает падение качества модели."
    )
    sc.expect_report("quality.by_version", "labels")
    sc.expect_http("GET", "/monitor/alerts", 200)
    return sc


# ---------------------------------------------------------------------------
# Алерты: input_quality, event_conflict, stream_lag, ack
# ---------------------------------------------------------------------------


def alerts(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "alerts",
        "алерты и подтверждения (input_quality, event_conflict, stream_lag, ack)",
        "input_quality оценивается только при успешном изменении времени: окно received ≥ 20 и доля invalid_events ≥ 5 % (границы: 10 записей с 50 % невалидных не открывают алерт, 19 + 1 — открывают, 23 + 1 — нет). GET /monitor/report окно не сбрасывает и алерт не открывает. event_conflict открывается по курсору конфликтов, после ack серия из трёх конфликтов даёт ровно один новый алерт. stream_lag при паузе ≥ 120 с не ложный. ack идемпотентен, неизвестный id → 404.",
        "За окно пришло 24 записи, одна невалидная. Откроется ли input_quality и при каком условии окно вообще будет оценено?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    sc.time("2015-01-12", "2015-01-05")
    zones4 = (ZONE_SINGLE, ZONE_SECOND, ZONES_MULTI[0], ZONES_MULTI[1])
    sc.note(
        "(a) received < 20: 5 валидных и 5 невалидных записей — доля 50 %, но алерта нет: окно оценивается только при изменении времени и требует received ≥ 20."
    )
    for i in range(5):
        sc.event(f"e-a1-{i}", zones4[i % 4], f"2015-01-{6 + i:02d}", 1 + i, "accepted")
    for i in range(5):
        sc.event_raw(
            {"event_id": f"e-x1-{i}", "zone_id": ZONE_SINGLE, "date": "2015-01-06"},
            "invalid_event",
        )
    sc.wait_boundary()
    sc.expect_status(received_total=10, invalid_events=5, attributed_new=5)
    sc.expect_report("input_quality.since_last_advance")
    sc.expect_alerts()
    sc.time("2015-01-19", "2015-01-05")
    sc.expect_alerts()
    sc.expect_report("input_quality.since_last_advance")
    sc.note(
        "(b) граница: 19 валидных + 1 невалидная = 20 записей, доля ровно 5 %. Отчёт показывает окно, но алерта нет: GET /monitor/report input_quality не оценивает."
    )
    for i in range(19):
        sc.event(
            f"e-a2-{i}", zones4[i % 4], f"2015-01-{13 + i // 4:02d}", 1, "accepted"
        )
    sc.event_raw(
        {
            "event_id": "e-x2",
            "zone_id": ZONE_SINGLE,
            "date": "2015-01-06",
            "trip_count": -5,
        },
        "invalid_event",
    )
    sc.wait_boundary()
    sc.expect_status(received_total=30, invalid_events=6, attributed_new=24)
    sc.expect_report("input_quality.since_last_advance")
    sc.expect_alerts()
    sc.time("2015-01-26", "2015-01-05")
    sc.expect_alerts(["input_quality"])
    sc.expect_report("input_quality.since_last_advance")
    index = sc.step("ack", kind="input_quality")
    sc.world.ack("input_quality")
    sc.expect(index, status_after="acknowledged", repeat_same_acked_at=True)
    sc.expect_http("POST", "/monitor/alerts/no-such-id/ack", 404, "alert_not_found")
    sc.expect_alerts()
    sc.note(
        "(c) 23 валидных + 1 невалидная = 4.2 % < 5 %: после изменения времени нового алерта нет."
    )
    for i in range(23):
        sc.event(
            f"e-a3-{i}", zones4[i % 4], f"2015-01-{20 + i // 4:02d}", 2, "accepted"
        )
    sc.event_raw(
        {"event_id": "e-x3", "zone_id": 999, "date": "2015-01-21", "trip_count": 1},
        "invalid_event",
    )
    sc.wait_boundary()
    sc.expect_status(received_total=54, invalid_events=7, attributed_new=47)
    sc.time("2015-02-02", "2015-01-05")
    sc.expect_alerts()
    sc.note(
        "(d) event_conflict: известный event_id с другим содержимым → conflict; алерт открывается при следующей оценке (продвижение или GET /monitor/report)."
    )
    sc.event("e-a2-0", zones4[0], "2015-01-13", 999, "conflict")
    sc.wait_boundary()
    sc.expect_status(conflicts=1)
    sc.expect_alerts()
    sc.expect_report("drift.status")
    sc.expect_alerts(["event_conflict"])
    index = sc.step("ack", kind="event_conflict")
    sc.world.ack("event_conflict")
    sc.expect(index, status_after="acknowledged")
    sc.note("Три конфликта между проверками → один новый алерт (курсор ушёл вперёд).")
    for i in range(1, 4):
        sc.event(
            f"e-a2-{i}", zones4[i % 4], f"2015-01-{13 + i // 4:02d}", 999, "conflict"
        )
    sc.wait_boundary()
    sc.expect_status(conflicts=4)
    sc.expect_report("drift.status")
    assert sum(1 for a in sc.world.alerts if a["kind"] == "event_conflict") == 2, (
        sc.world.alerts
    )
    sc.expect_alerts(["event_conflict"])
    index = sc.step("ack", kind="event_conflict")
    sc.world.ack("event_conflict")
    sc.expect(index, status_after="acknowledged")
    sc.expect_alerts()
    sc.note(
        "(e) stream_lag: пауза after_receive(event); событие ждёт ≥ 125 с → oldest_pending_idle_seconds ≥ 120 → алерт warning (пауза не делает его ложным). После resume pending обнуляется."
    )
    sc.step("pause", point="after_receive", kind="event")
    lag_payload = {
        "event_id": "e-lag-1",
        "zone_id": ZONE_SINGLE,
        "date": "2015-01-28",
        "trip_count": 3,
    }
    index = sc.step(
        "event",
        payload=lag_payload,
        outcome="pending: обработчик остановлен в after_receive",
    )
    sc.expect(index, events_pending=1, received_total_unchanged=58)
    index = sc.step("expect_pause", point="after_receive")
    sc.expect(
        index,
        armed=False,
        paused_at="UTC ISO, не null",
        detail={"id": "ID записи потока", "event_id": "e-lag-1", "request_id": None},
    )
    index = sc.step("wait_seconds", seconds=125)
    sc.expect(index, oldest_pending_idle_seconds_min=120.0, events_pending=1)
    sc.expect_alerts(["stream_lag"])
    sc.world.alerts.insert(
        0, {"kind": "stream_lag", "severity": "warning", "status": "open"}
    )
    sc.step("resume")
    assert sc.world.apply_event(lag_payload) == "accepted"
    sc.wait_boundary()
    sc.expect_status(received_total=59, attributed_new=48, duplicates=0)
    sc.expect_alerts(["stream_lag"])
    index = sc.step("ack", kind="stream_lag")
    sc.world.ack("stream_lag")
    sc.expect(index, status_after="acknowledged")
    sc.expect_report("drift.status")
    sc.expect_alerts()
    return sc


# ---------------------------------------------------------------------------
# E1–E3 — допуск обеих ветвей, идентичность оценки, граница delta
# ---------------------------------------------------------------------------


def admission_scenario(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "admission",
        "допуск обеих ветвей и граница delta (E1–E3)",
        "Курсные кандидаты против фикстуры на локальном validation.json: подходящий — admit, неподходящий — reject (delta_not_met); evaluate не меняет активную версию; повтор evaluation_id с тем же payload возвращает исходное решение, с другим — 409; активация по evaluation_id, устаревшая оценка — candidate_not_admitted; граница <=: delta ровно в разности MAE допускает, на 1e-6 больше — отклоняет.",
        "Delta увеличили ровно до разности MAE двух кандидатов, а затем ещё на 1e-6. Что изменится в решении и почему граница включительна?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        delta="<из policy: 300 в stage-копии, далее — точная разность>",
    )
    sc.reset()
    feed_history(sc, ctx, "2015-01-05", "2016-09-26")
    sc.wait_boundary()
    sc.time("2016-09-26", "2016-09-26")
    install_candidates(sc)
    record = ctx.validation["records"][0]
    index = sc.step(
        "predict_direct", version=list(FIXTURE), features=record["features"]
    )
    sc.expect(
        index,
        http=200,
        value=bd.predict(ctx.weights[FIXTURE], record["features"]),
        note="вектор — record 0 validation.json",
    )
    index = sc.step(
        "predict_direct", version=list(FIXTURE), features=record["features"][:10]
    )
    sc.expect(
        index, http=409, code="incompatible_model", note="размерность 10 вместо 11"
    )
    activate_fixture(sc, "a-fx-1")
    sc.expect_model(
        model_name=FIXTURE[0],
        model_version=FIXTURE[1],
        previous_version=None,
        last_evaluation=None,
        failure_streak=0,
    )
    sc.activate(
        FIXTURE[0],
        FIXTURE[1],
        "a-fx-2",
        initial=True,
        expect_status=409,
        expect_code="candidate_not_admitted",
    )
    sc.activate(
        SUITABLE[0],
        SUITABLE[1],
        "a-s-0",
        initial=True,
        expect_status=409,
        expect_code="candidate_not_admitted",
    )
    evaluate(sc, "ev-1", SUITABLE)
    sc.expect_model(
        model_name=FIXTURE[0],
        model_version=FIXTURE[1],
        last_evaluation_decision="admit",
    )
    evaluate(sc, "ev-2", UNSUITABLE)
    sc.expect_model(
        model_name=FIXTURE[0],
        model_version=FIXTURE[1],
        last_evaluation_decision="reject",
    )
    evaluate(sc, "ev-1", SUITABLE)
    evaluate(sc, "ev-1", UNSUITABLE, status=409, code="conflict")
    evaluate(sc, "ev-9", (SUITABLE[0], "9"), status=404, code="model_not_found")
    sc.activate(
        UNSUITABLE[0],
        UNSUITABLE[1],
        "a-u-1",
        evaluation_id="ev-2",
        expect_status=409,
        expect_code="candidate_not_admitted",
    )
    sc.activate(SUITABLE[0], SUITABLE[1], "a-s-1", evaluation_id="ev-1")
    sc.expect_model(
        model_name=SUITABLE[0],
        model_version=SUITABLE[1],
        previous_model_name=FIXTURE[0],
        previous_version=FIXTURE[1],
    )
    sc.activate(SUITABLE[0], SUITABLE[1], "a-s-1", evaluation_id="ev-1")
    sc.activate(
        UNSUITABLE[0],
        UNSUITABLE[1],
        "a-s-1",
        evaluation_id="ev-2",
        expect_status=409,
        expect_code="conflict",
    )
    sc.note(
        "Устаревание: смена состояния активации (возврат на фикстуру) делает оценку ev-1 недействительной; свежая оценка ev-3 снова допускает."
    )
    activate_fixture(sc, "a-fx-3")
    sc.activate(
        SUITABLE[0],
        SUITABLE[1],
        "a-s-2",
        evaluation_id="ev-1",
        expect_status=409,
        expect_code="candidate_not_admitted",
    )
    evaluate(sc, "ev-3", SUITABLE)
    sc.activate(SUITABLE[0], SUITABLE[1], "a-s-3", evaluation_id="ev-3")
    sc.expect_model(
        model_name=SUITABLE[0],
        model_version=SUITABLE[1],
        previous_model_name=FIXTURE[0],
        previous_version=FIXTURE[1],
    )
    edge = ctx.mae_validation["fixture"] - ctx.mae_validation["suitable"]
    sc.note(
        f"Граница <= (в копии stage-каталога, policy.delta в request.json): delta_edge = mae_active − mae_candidate = {edge!r}."
    )
    for label, delta, decision, reason in (
        ("ровно", edge, "admit", None),
        ("+1e-6", edge + 1e-6, "reject", "delta_not_met"),
        ("−1e-6", edge - 1e-6, "admit", None),
    ):
        index = sc.step("stage_copy", policy={"delta": delta}, label=label)
        sc.expect(index, delta=delta)
        evaluate(sc, f"ev-edge-{label}", SUITABLE, delta=delta)
    return sc


# ---------------------------------------------------------------------------
# T1, V1–V2 — настоящее переобучение и свой кандидат
# ---------------------------------------------------------------------------


def retrain(ctx: Ctx) -> Scenario:
    world = ctx.world()
    world.activate(STUDENT_MODEL)
    sc = ctx.scenario(
        "retrain",
        "настоящее переобучение и свой кандидат (T1, V1–V2)",
        "POST /admin/retrain запускает ваш train_entrypoint: новый артефакт с верными хешами, ровно один новый run MLflow с тегами (trigger=manual), компонент новой версии отвечает прямым вызовом (два равных ответа), активная версия не менялась. При admit — activate по evaluation_id, подать N прогнозов, убедиться, что обслуживает новая версия; честный reject допустим.",
        "После retrain в models/ появилась новая версия, а GET /model показывает прежнюю. Какие два наблюдения различают «обучение состоялось» и «кандидат выпущен»?",
        world=world,
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    sc.train_initial("a-init-1")
    sc.expect_model(model_version="1", previous_version=None, failure_streak=0)
    index = sc.step("retrain", body={})
    sc.expect(
        index,
        http=200,
        fields=[
            "run_id",
            "model_name",
            "candidate_version",
            "evaluation_id",
            "decision",
            "reason",
        ],
        run_id="непустая строка",
        candidate_version="следующая свободная версия (обычно '2')",
        decision=["admit", "reject"],
        reason=None,
    )
    index = sc.step(
        "expect_mlflow",
        run="run_id из ответа",
        tags={
            "hw6.model_name": "model_name",
            "hw6.model_version": "candidate_version",
            "hw6.window_from": "окно",
            "hw6.window_until": "окно",
            "hw6.mae_train": "число",
            "hw6.trigger": "manual",
        },
    )
    sc.expect(index, experiment="hw6", exactly_one_new_run=True)
    index = sc.step(
        "expect_files",
        path="models/<model_name>/<candidate_version>/",
        files=["pipeline.joblib | weights.json | …", "schema.json", "manifest.json"],
    )
    sc.expect(index, hashes_match_manifest=True, files=3)
    sc.expect_model(
        model_version="1", last_evaluation="обновилось по завершении оценки"
    )
    index = sc.step("expect_components", version="candidate_version из ответа")
    sc.expect(
        index,
        address="host:port из GET /model/components",
        predict_twice_equal=True,
        tolerance=1e-9,
        value_min=0,
    )
    index = sc.step(
        "activate",
        body={
            "model_name": "<model_name из ответа retrain>",
            "model_version": "<candidate_version>",
            "activation_id": "a-v1",
            "evaluation_id": "<evaluation_id из ответа>",
        },
        status="200 если decision = admit, иначе 409 candidate_not_admitted",
    )
    sc.expect(
        index,
        note="активация только по действительному evaluation_id; после reject — остаётся v1",
    )
    sc.step(
        "serve",
        count=5,
        note="5 заданий POST /forecast; GET /forecasts/{id}: model_version = кандидат, value конечное ≥ 0; повторный прямой вызов компонента тем же вектором даёт то же значение (1e-9)",
    )
    sc.expect_http("GET", "/model/components", 200)
    return sc


# ---------------------------------------------------------------------------
# Политика запуска A–E и расхождение n (R1–R6)
# ---------------------------------------------------------------------------


def launch_policy(ctx: Ctx) -> Scenario:
    world = ctx.world()
    world.activate(STUDENT_MODEL)
    sc = ctx.scenario(
        "launch_policy",
        "политика запуска переобучения A–E и расхождение счётчиков n (R1–R6)",
        "Пять «плохих» недель: факты собираются из сохранённых прогнозов (demand = round(value) + 5000), поэтому MAE действующей версии ≈ 5000 независимо от модели. A: зрелых ≥ min_matured и MAE > quality_threshold → авто-запуск (run с trigger=auto). C: зрелых < min_matured → запуска нет. E: повтор /admin/time без изменения → второго запуска нет. R6: окно [now − 90, now) опустело ниже min, накопительный n ≥ min и алерт quality открыт → запуска нет. B и D — в копиях состояния с другими порогами.",
        "Накопительно зрелых 215 и алерт quality открыт, а авто-запуска нет. Какой счётчик считает триггер и почему он разошёлся с алертом?",
        world=world,
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        policy="min_matured 200, quality_threshold 4000 (из request.json)",
    )
    sc.reset()
    sc.train_initial("a-init-1")
    sc.note(
        "Недели W0 = 2015-01-05 … W4 = 2015-02-02: пакет 43 заданий на as_of = W_k, затем факты недели из сохранённых значений с ошибкой 5000, затем продвижение now = closed_until = W_{k+1}."
    )
    error = 5000
    weeks = [D("2015-01-05") + WEEK * k for k in range(16)]
    for k in range(5):
        as_of = _iso(weeks[k])
        sc.batch_all(f"b-pol-{k}", f"r-pol-{k}", as_of)
        sc.craft_week(f"r-pol-{k}", as_of, error)
        sc.wait_boundary()
        index = sc.time(_iso(weeks[k + 1]), _iso(weeks[k + 1]))
        n = 43 * (k + 1)
        run_expected = n >= 200
        sc.expect(
            index,
            status=200,
            changed=True,
            retrain=None
            if not run_expected
            else {"run_id": "строка", "trigger": "auto", "decision": ["admit", "reject"]},
            quality_n=n,
            quality_mae_between=[error - 0.5, error + 0.5],
            quality_status="insufficient_data" if n < 200 else "degraded",
            quality_alert_open=run_expected,
            note="A: зрелых ≥ min_matured и MAE > порога → авто-запуск" if run_expected else "C: зрелых < min_matured → запуска нет",
        )
        sc.expect_alerts(["quality"] if run_expected else [])
        n = 43 * (k + 1)
        run_expected = n >= 200
        sc.expect(
            index,
            status=200,
            retrain=None
            if not run_expected
            else {
                "run_id": "строка",
                "trigger": "auto",
                "decision": ["admit", "reject"],
            },
            quality_n=n,
            quality_mae_between=[error - 0.5, error + 0.5],
            quality_status="insufficient_data" if n < 200 else "degraded",
            quality_alert_open=n >= 200,
        )
        sc.expect_alerts(["quality"] if run_expected else [])
    sc.expect_report("labels", "quality.by_version")
    index = sc.time(_iso(weeks[5]), _iso(weeks[5]))
    sc.expect(
        index,
        status=200,
        retrain=None,
        note="E: то же время — окно не изменилось, нового вызова политики нет",
    )
    index = sc.time(_iso(weeks[15]), _iso(weeks[5]))
    sc.expect(index, status=200, changed=True, retrain=None, window_matured=86, cumulative_n=215, quality_alert_open=True, note="R6: в окне [now − 90, now) осталось 2 плохие недели (86 < 200), накопительно 215 ≥ 200 — алерт есть, запуска нет")
    sc.expect_alerts(["quality"])
    sc.expect(
        index,
        status=200,
        retrain=None,
        window_matured=86,
        cumulative_n=215,
        quality_alert_open=True,
        note="R6: в окне [now−90, now) осталось 2 недели плохих (86 < 200), накопительно 215 ≥ 200 — алерт есть, запуска нет",
    )
    sc.expect_alerts(["quality"])
    sc.note(
        "B (порог завышен): в копии stage-каталога поставьте policy.quality_threshold = 6000 и повторите шаги с чистой среды: на пятом продвижении retrain = null, алерта quality нет. D (drift открыт, качество в норме): после drift.json (алерт drift открыт) подайте пять «хороших» недель (craft_week с error 0, MAE ≈ 0.2 < 4000): каждое продвижение даёт retrain = null при открытом drift. Триггер «ИЛИ» и «retrain по drift» падают на B и D соответственно."
    )
    return sc


def retrain_disabled(ctx: Ctx) -> Scenario:
    world = ctx.world()
    world.activate(STUDENT_MODEL)
    sc = ctx.scenario(
        "retrain_disabled",
        "отключённое переобучение (инвариант скора)",
        "retrain_enabled: false в policy (в скор-прогоне ставит проверка): при накопительной MAE выше порога и зрелых ≥ min поле retrain ответа /admin/time всегда null; ручной POST /admin/retrain возвращает reject/retrain_disabled, не запуская конвейер; активация без действительного допуска → candidate_not_admitted; версия и хеши артефактов неизменны.",
        "Политика выключила переобучение. Какие три наблюдения показывают, что конвейер действительно не запускался?",
        world=world,
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        policy="копия stage-каталога с retrain_enabled: false",
    )
    sc.reset()
    index = sc.step("stage_copy", policy={"retrain_enabled": False})
    sc.expect(index, policy={"retrain_enabled": False})
    sc.train_initial("a-init-1")
    index = sc.step(
        "snapshot",
        what="model_name, model_version, SHA-256 файлов артефакта, число runs в MLflow",
    )
    sc.expect(index, note="зафиксируйте до эксперимента")
    weeks = [D("2015-01-05") + WEEK * k for k in range(16)]
    for k in range(5):
        as_of = _iso(weeks[k])
        sc.batch_all(f"b-dis-{k}", f"r-dis-{k}", as_of)
        sc.craft_week(f"r-dis-{k}", as_of, 5000)
        sc.wait_boundary()
        index = sc.time(_iso(weeks[k + 1]), _iso(weeks[k + 1]))
        sc.expect(index, status=200, retrain=None, note="поле retrain всегда null при retrain_enabled: false")
    index = sc.step("retrain", body={})
    sc.expect(
        index,
        http=200,
        run_id=None,
        model_name=None,
        candidate_version=None,
        evaluation_id=None,
        decision="reject",
        reason="retrain_disabled",
    )
    index = sc.step("expect_mlflow", runs="число runs с тегом hw6.trigger")
    sc.expect(index, unchanged=True, new_runs=0)
    index = sc.step("expect_files", path="models/")
    sc.expect(index, unchanged=True, new_versions=0)
    sc.activate(
        "student-model",
        "2",
        "a-cheat",
        initial=True,
        expect_status=409,
        expect_code="candidate_not_admitted",
    )
    sc.expect_model(model_version="1")
    return sc


# ---------------------------------------------------------------------------
# Граница пакета
# ---------------------------------------------------------------------------


def batch_boundary(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "batch_boundary",
        "граница пакета и единый момент фиксации",
        "Два пакета подряд (записи в потоке соседние — границей не считаются). Во втором пакете в начале повтор завершённого задания и конфликтующий request_id (версию не фиксируют), затем новые. Пауза после первого валидного нового элемента, активация новой версии между элементами, рестарт обработчика посреди пакета: все новые элементы пакета несут версию первого валидного нового элемента, у соседнего пакета — своя; конфликт отклонён обработчиком (conflict, счётчик, журнал), не ok.",
        "Активация прошла между элементами одного пакета. Какую версию получат остальные новые элементы этого пакета и почему у следующего пакета она другая?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    evaluate(sc, "ev-b", SUITABLE)
    sc.time("2015-01-12", "2015-01-05")
    sc.batch(
        "b-1",
        [
            ("r-b1-1", SLICE_SINGLE, "2015-01-12"),
            ("r-b1-2", SLICE_SECOND, "2015-01-12"),
        ],
        ["queued", "queued"],
    )
    sc.wait_boundary(complete=["r-b1-1", "r-b1-2"])
    sc.expect_forecast("r-b1-1")
    sc.expect_forecast("r-b1-2")
    sc.step("pause", point="after_choice_write")
    sc.batch(
        "b-2",
        [
            ("r-b1-1", SLICE_SINGLE, "2015-01-12"),
            ("r-b1-1", SLICE_SINGLE, "2015-01-19"),
            ("r-b2-1", SLICE_SINGLE, "2015-01-12"),
            ("r-b2-2", SLICE_MULTI, "2015-01-12"),
            ("r-b2-3", SLICE_AIRPORTS, "2015-01-12"),
        ],
        ["ok", "conflict", "queued", "queued", "queued"],
    )
    index = sc.step("expect_pause", point="after_choice_write")
    sc.expect(
        index,
        paused_at="UTC ISO, не null",
        detail={
            "request_id": "r-b2-1",
            "model_name": FIXTURE[0],
            "model_version": FIXTURE[1],
            "slice": SLICE_SINGLE,
            "features": "не раскрываются",
        },
    )
    sc.expect_forecast("r-b2-1", pending=True)
    sc.expect_status(requests_conflict=1)
    sc.activate(SUITABLE[0], SUITABLE[1], "a-b2", evaluation_id="ev-b")
    sc.step("kill_restart", service="handler_services из manifest.json")
    sc.note(
        "Пауза в памяти и перезапуск не переживает; после рестарта обработчик продолжает пакет с теми же сохранёнными выборами."
    )
    sc.wait_boundary(complete=["r-b2-1", "r-b2-2", "r-b2-3"])
    for rid in ("r-b2-1", "r-b2-2", "r-b2-3"):
        row = sc.world.saved[rid]
        assert (row["model_name"], row["model_version"]) == FIXTURE, rid
        sc.expect_forecast(rid)
    sc.expect_forecast("r-b1-1")
    sc.expect_status(forecasts_written=5, requests_conflict=1)
    index = sc.step("expect_batch_records", stream="hw6:requests")
    sc.expect(
        index,
        batch_id_on_records="записи пакета b-2 несут поле batch_id = 'b-2', одиночные — нет",
    )
    sc.batch("b-3", [("r-b3-1", SLICE_SINGLE, "2015-01-12")], ["queued"])
    sc.wait_boundary(complete=["r-b3-1"])
    sc.expect_forecast("r-b3-1")
    assert (
        sc.world.saved["r-b3-1"]["model_name"],
        sc.world.saved["r-b3-1"]["model_version"],
    ) == SUITABLE
    return sc


# ---------------------------------------------------------------------------
# B1–B3 — серия отказов и откат (rollback_failures = 2)
# ---------------------------------------------------------------------------


def rollback(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "rollback",
        "серия отказов, автоматический и ручной откат (B1–B3, rollback_failures = 2)",
        "В копии stage-каталога rollback_failures = 2 (≠ 3). Единица отказа — задание с ошибкой вызова модели: повтор отказавшего задания не считается, успех между отказами сбрасывает серию, откат ровно на N-м отказе разных заданий. Зафиксированные задания ждут и завершаются с сохранённым выбором после восстановления. После отката автоматический откат не вооружён; ручной rollback идемпотентен по rollback_id.",
        "rollback_failures = 2, но после первого отказа серия не привела к откату даже после третьего. Что сбросило серию и что означает «вооружён»?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        policy="копия stage-каталога с rollback_failures: 2",
    )
    sc.reset()
    index = sc.step("stage_copy", policy={"rollback_failures": 2})
    sc.expect(index, policy={"rollback_failures": 2})
    install_candidates(sc)
    activate_fixture(sc)
    sc.expect_http(
        "POST",
        "/admin/rollback",
        409,
        "no_previous_version",
        body={"reason": "нет прежней", "rollback_id": "rb-0"},
    )
    evaluate(sc, "ev-rb", SUITABLE)
    sc.activate(SUITABLE[0], SUITABLE[1], "a-rb-2", evaluation_id="ev-rb")
    sc.expect_model(
        model_name=SUITABLE[0],
        model_version=SUITABLE[1],
        previous_model_name=FIXTURE[0],
        previous_version=FIXTURE[1],
        failure_streak=0,
    )
    sc.time("2015-01-12", "2015-01-05")
    sc.note(
        "Блокировка адреса активной версии (course-candidate/2 из GET /model/components): режим reject — соединение сбрасывается; остальные версии продолжают отвечать."
    )
    sc.step("block", model_name=SUITABLE[0], model_version=SUITABLE[1], mode="reject")
    sc.request("r-rb-1", SLICE_SINGLE, "2015-01-12")
    sc.step("wait_failure", request_id="r-rb-1")
    sc.expect_model(failure_streak=1, model_version=SUITABLE[1], last_rollback=None)
    sc.expect_forecast("r-rb-1", pending=True)
    sc.request("r-rb-1", SLICE_SINGLE, "2015-01-12", outcome="replay")
    sc.step("wait_seconds", seconds=5)
    sc.expect_model(
        failure_streak=1, note="повтор отказавшего задания — не единица серии"
    )
    sc.request("r-rb-2", SLICE_SECOND, "2015-01-12")
    sc.step("wait_rollback")
    sc.expect_model(
        failure_streak=2,
        model_name=FIXTURE[0],
        model_version=FIXTURE[1],
        previous_model_name=SUITABLE[0],
        previous_version=SUITABLE[1],
        last_rollback_kind="automatic",
        last_rollback_from=SUITABLE,
        last_rollback_to=FIXTURE,
    )
    sc.world.activate(FIXTURE)  # автоматический откат: новым заданиям — фикстура
    sc.expect_forecast("r-rb-1", pending=True)
    sc.expect_forecast("r-rb-2", pending=True)
    index = sc.step("expect_status", requests_pending=2)
    sc.expect(index, requests_pending=2, note="фиктивного прогноза нет")
    sc.step("unblock", model_name=SUITABLE[0], model_version=SUITABLE[1])
    sc.wait_boundary(complete=["r-rb-1", "r-rb-2"])
    sc.world.complete("r-rb-1")
    sc.world.complete("r-rb-2")
    for rid in ("r-rb-1", "r-rb-2"):
        row = sc.world.saved[rid]
        assert (row["model_name"], row["model_version"]) == SUITABLE
        sc.expect_forecast(rid)
    sc.request("r-rb-3", SLICE_SINGLE, "2015-01-12")
    sc.wait_boundary(complete=["r-rb-3"])
    sc.expect_forecast("r-rb-3")
    assert (
        sc.world.saved["r-rb-3"]["model_name"],
        sc.world.saved["r-rb-3"]["model_version"],
    ) == FIXTURE
    sc.note(
        "После отката автоматический откат не вооружён: серия отказов версии, на которую вернулись, не ведёт к повторному откату; успех сбрасывает серию."
    )
    sc.step("block", model_name=FIXTURE[0], model_version=FIXTURE[1], mode="reject")
    sc.request("r-rb-4", SLICE_SINGLE, "2015-01-12")
    sc.step("wait_failure", request_id="r-rb-4")
    sc.expect_model(failure_streak=1)
    sc.step("unblock", model_name=FIXTURE[0], model_version=FIXTURE[1])
    sc.wait_boundary(complete=["r-rb-4"])
    sc.expect_model(
        failure_streak=0, note="успешный вызов после восстановления сбросил серию"
    )
    sc.step("block", model_name=FIXTURE[0], model_version=FIXTURE[1], mode="reject")
    for rid in ("r-rb-5", "r-rb-6"):
        sc.request(rid, SLICE_SECOND, "2015-01-12")
    sc.step("wait_streak", value=2)
    sc.expect_model(
        failure_streak=2,
        model_version=FIXTURE[1],
        last_rollback_kind="automatic",
        note="два отказа подряд — откат не сработал: не вооружён после предыдущего отката",
    )
    sc.step("unblock", model_name=FIXTURE[0], model_version=FIXTURE[1])
    sc.wait_boundary()
    sc.expect_model(failure_streak=0)
    sc.note(
        "Ручной откат: rollback_id — ключ идемпотентности; новый rollback_id — переключение на текущую previous_version."
    )
    index = sc.step("rollback", body={"reason": "manual check", "rollback_id": "rb-1"})
    sc.expect(
        index,
        http=200,
        model_name=SUITABLE[0],
        model_version=SUITABLE[1],
        previous_model_name=FIXTURE[0],
        previous_version=FIXTURE[1],
        last_rollback_kind="manual",
    )
    sc.world.activate(SUITABLE)
    index = sc.step("rollback", body={"reason": "manual check", "rollback_id": "rb-1"})
    sc.expect(
        index,
        http=200,
        same_state_id=True,
        note="тот же rollback_id и payload — сохранённый результат, без переключения",
    )
    index = sc.step(
        "rollback", body={"reason": "другая причина", "rollback_id": "rb-1"}
    )
    sc.expect(index, http=409, code="conflict")
    index = sc.step("rollback", body={"reason": "back", "rollback_id": "rb-2"})
    sc.expect(
        index,
        http=200,
        model_name=FIXTURE[0],
        model_version=FIXTURE[1],
        previous_model_name=SUITABLE[0],
        previous_version=SUITABLE[1],
        note="новый rollback_id — новое переключение на текущую previous_version (SUITABLE)",
    )
    sc.world.activate(FIXTURE)
    sc.note(
        "B3: с rollback_failures = 3 (stage-копия без правок) та же серия не откатывает на втором отказе и откатывает ровно на третьем."
    )
    return sc


# ---------------------------------------------------------------------------
# Точки остановки и восстановление
# ---------------------------------------------------------------------------


def pause(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "pause",
        "четыре точки остановки, SIGKILL и перезапуск (§16)",
        "Каждый блок начинается с чистой среды и установки фикстуры. Пауза → подача записи → наблюдение через API → SIGKILL обработчика → перезапуск на тех же томах → граница → контроль отсутствия потерь и дублей. Состояние armed не переживает перезапуск.",
        "В after_state_write счётчики уже обновлены, а запись ещё не подтверждена. Что увидим после SIGKILL и почему attributed_new не удвоится?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    blocks = [
        (
            "after_receive",
            "event",
            "запись в XPENDING (events_pending = 1), состояние не изменено: received_total = 0, attributed_new = 0",
            "received_total = 1, attributed_new = 1, duplicates = 0; спрос ровно 20",
        ),
        (
            "after_state_write",
            "event",
            "запись в XPENDING (events_pending = 1), счётчики уже обновлены: received_total = 1, attributed_new = 1",
            "то же без удвоения: attributed_new = 1, спрос ровно 20",
        ),
        (
            "after_choice_write",
            "forecast",
            "выбор сохранён: GET /forecasts/r-rec3 → pending, requests_pending = 1, forecasts_written = 0",
            "ok с зафиксированным выбором (фикстура), forecasts_written = 1, requests_pending = 0",
        ),
        (
            "after_result_write_before_ack",
            "forecast",
            "прогноз уже сохранён (полный JSON 200), requests_pending = 1",
            "результат байт-в-байт прежний, forecasts_written = 1, requests_pending = 0",
        ),
    ]
    for n, (point, kind, before, after) in enumerate(blocks, start=1):
        sc.reset()
        install_candidates(sc)
        activate_fixture(sc, f"a-rec-{n}")
        sc.time("2015-01-12", "2015-01-05")
        body = {"point": point}
        if kind == "event":
            body["kind"] = "event"
        index = sc.step("pause", **body)
        sc.expect(index, armed=True)
        if kind == "event":
            payload = {
                "event_id": f"e-rec{n}",
                "zone_id": ZONE_SINGLE,
                "date": "2015-01-06",
                "trip_count": 20,
            }
            sc.step("event", payload=payload, outcome="останавливается в точке")
            index = sc.step("expect_pause", point=point)
            sc.expect(
                index,
                armed=False,
                paused_at="UTC ISO",
                before=before,
                detail={"id": "ID записи", "event_id": f"e-rec{n}", "request_id": None},
            )
            sc.step("kill_restart", service="handler_services из manifest.json")
            assert sc.world.apply_event(payload) == "accepted"
            sc.wait_boundary()
            sc.expect_status(
                received_total=1, attributed_new=1, duplicates=0, forecasts_written=0
            )
            sc.expect_facts(SLICE_SINGLE, "2015-01-05", demand=20)
        else:
            rid = f"r-rec{n}"
            sc.request(rid, SLICE_SINGLE, "2015-01-12")
            index = sc.step("expect_pause", point=point)
            sc.expect(
                index,
                armed=False,
                paused_at="UTC ISO",
                before=before,
                detail={
                    "id": "ID записи",
                    "event_id": None,
                    "request_id": rid,
                    "model_name": FIXTURE[0],
                    "model_version": FIXTURE[1],
                    "slice": SLICE_SINGLE,
                }
                if point == "after_choice_write"
                else {"id": "ID записи", "event_id": None, "request_id": rid},
            )
            if point == "after_choice_write":
                sc.expect_forecast(rid, pending=True)
            else:
                sc.world.complete(rid)
                sc.expect_forecast(rid)
            sc.step("kill_restart", service="handler_services из manifest.json")
            sc.wait_boundary(complete=[rid] if point == "after_choice_write" else [])
            sc.expect_forecast(rid)
            sc.expect_status(forecasts_written=1, received_total=0)
        index = sc.step("expect_pause_state")
        sc.expect(
            index,
            armed=False,
            note="вооружение паузы в памяти: после перезапуска не переживает",
        )
    return sc


# ---------------------------------------------------------------------------
# Недоступность модели
# ---------------------------------------------------------------------------


def model_unavailable(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "model_unavailable",
        "недоступность модели: 503 разведены (§14, §15)",
        "Адрес активной версии заблокирован (режим drop — соединение висит). POST /forecast и /forecast/batch всегда 202, задание ждёт (requests_pending ≥ 1), фиктивного прогноза нет; события обрабатываются; управление, мониторинг и чтение доступны; 503 model_unavailable возвращает только синхронный POST /admin/evaluate. Другая версия отвечает; после восстановления — ровно один результат с сохранённым выбором.",
        "Компонент активной версии недоступен. Какие вызовы вернут 503, какие 202, и что увидит GET /forecasts/{id}?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    evaluate(sc, "ev-u", SUITABLE)
    sc.time("2015-01-12", "2015-01-05")
    sc.step("block", model_name=FIXTURE[0], model_version=FIXTURE[1], mode="drop")
    sc.request("r-u1", SLICE_SINGLE, "2015-01-12")
    sc.wait_boundary()
    sc.expect_forecast("r-u1", pending=True)
    index = sc.step("expect_status", requests_pending=1, forecasts_written=0)
    sc.expect(index, requests_pending=1, forecasts_written=0)
    sc.event("e-u2", ZONE_SECOND, "2015-01-07", 5, "accepted")
    sc.wait_boundary()
    sc.expect_status(attributed_new=1, events_pending=0)
    sc.expect_http(
        "POST",
        "/forecast",
        202,
        body={"request_id": "r-u1", "slice": SLICE_SINGLE, "as_of": "2015-01-12"},
    )
    sc.batch(  # 202 всегда, даже при недоступном компоненте; задание ждёт
        "b-u3",
        [("r-u3", SLICE_SECOND, "2015-01-12")],
        ["queued"],
    )
    sc.expect_http("GET", "/model", 200)
    sc.expect_http("GET", "/stream/status", 200)
    sc.expect_http("GET", "/monitor/report", 200)
    sc.expect_http(
        "POST",
        "/admin/time",
        200,
        body={"now": "2015-01-12", "closed_until": "2015-01-05"},
    )
    sc.expect_http(
        "POST",
        "/admin/evaluate",
        503,
        "model_unavailable",
        body={
            "model_name": UNSUITABLE[0],
            "candidate_version": UNSUITABLE[1],
            "evaluation_id": "ev-u2",
        },
    )
    sc.activate(SUITABLE[0], SUITABLE[1], "a-u2", evaluation_id="ev-u")
    sc.request("r-u4", SLICE_SECOND, "2015-01-12")
    sc.wait_boundary(complete=["r-u4"])
    sc.expect_forecast("r-u4")
    sc.expect_forecast("r-u1", pending=True)
    index = sc.step("expect_status", requests_pending=2)
    sc.expect(
        index,
        requests_pending=2,
        note="r-u1 и r-u3 ждут заблокированную фикстуру; r-u4 обслужен кандидатом",
    )
    sc.step("unblock", model_name=FIXTURE[0], model_version=FIXTURE[1])
    sc.wait_boundary(complete=["r-u1", "r-u3"])
    sc.expect_forecast("r-u1")
    sc.expect_forecast("r-u3")
    index = sc.step("expect_status", requests_pending=0, forecasts_written=3)
    sc.expect(index, requests_pending=0, forecasts_written=3)
    return sc


# ---------------------------------------------------------------------------
# Наблюдаемость
# ---------------------------------------------------------------------------


def observability(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "observability",
        "метрики, Prometheus и Grafana (G1)",
        "GET /metrics в Prometheus exposition: семь обязательных семейств с объявленными словарями меток, значения согласованы с /monitor/report и /stream/status. Известное изменение состояния (задание, задержанное в after_receive) видно в Prometheus после scrape как pending = 1 и возвращается к 0; панели provisioned dashboard отвечают через datasource, а не статикой.",
        "Задание задержано в паузе. Какой ряд в Prometheus покажет это изменение и почему без scrape его не видно?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
    )
    sc.reset()
    install_candidates(sc)
    activate_fixture(sc)
    sc.time("2015-01-12", "2015-01-05")
    sc.event("e-g1", ZONE_SINGLE, "2015-01-06", 100, "accepted")
    sc.event("e-g1", ZONE_SINGLE, "2015-01-06", 100, "duplicate")
    sc.event_raw(
        {"event_id": "e-g2", "zone_id": ZONE_SINGLE, "date": "2015-01-06"},
        "invalid_event",
    )
    sc.request("r-g1-1", SLICE_SINGLE, "2015-01-12")
    sc.wait_boundary(complete=["r-g1-1"])
    index = sc.step("expect_metrics")
    value = sc.world.saved["r-g1-1"]["value"]
    sc.expect(
        index,
        hw6_events_total={
            "accepted": 1,
            "duplicate": 1,
            "invalid_event": 1,
            "conflict": 0,
            "closed_past": 0,
        },
        hw6_forecasts_total={"student? нет: model_name=course-fixture, version=1": 1},
        hw6_forecast_value={
            "count": 1,
            "sum": value,
            "buckets_le": ["0", "1000", "10000", "50000", "+Inf"],
        },
        hw6_quality_mae="нет series: n = 0 (not_assessed)",
        hw6_drift_statistic="нет series: n = 0 → statistic = null",
        hw6_pending={"events": 0, "requests": 0},
        hw6_alerts_open={
            k: 0
            for k in (
                "drift",
                "input_quality",
                "event_conflict",
                "stream_lag",
                "quality",
            )
        },
        agrees_with_report=True,
    )
    sc.step("pause", point="after_receive", kind="forecast")
    sc.request("r-g1-2", SLICE_SECOND, "2015-01-12")
    index = sc.step(
        "prometheus_query",
        query='sum(hw6_pending{stream="requests"})',
        wait_scrape=True,
    )
    sc.expect(index, value=1.0, note="после scrape; до него ряд может ещё показывать 0")
    sc.step("resume")
    sc.wait_boundary(complete=["r-g1-2"])
    index = sc.step("prometheus_query", query='sum(hw6_pending{stream="requests"})')
    sc.expect(index, value=0.0)
    for query, expected in (
        ("sum(hw6_forecasts_total)", 2),
        ("sum(hw6_events_total)", 3),
        ('sum(hw6_events_total{kind="accepted"})', 1),
        ('sum(hw6_events_total{kind="invalid_event"})', 1),
        ('sum(hw6_events_total{kind="duplicate"})', 1),
        ("sum(hw6_forecast_value_count)", 2),
        ("sum(hw6_alerts_open)", 0),
    ):
        index = sc.step("prometheus_query", query=query)
        sc.expect(index, value=float(expected))
    index = sc.step(
        "grafana",
        dashboard="provisioned",
        panels=["спрос", "MAE", "сдвиг", "поток", "алерты"],
    )
    sc.expect(
        index,
        datasource="provisioned Prometheus",
        panels_answer_through_datasource=True,
        static_panels=0,
    )
    return sc


# ---------------------------------------------------------------------------
# Прокси
# ---------------------------------------------------------------------------


def proxy(ctx: Ctx) -> Scenario:
    sc = ctx.scenario(
        "proxy",
        "открытый прокси: 52 недели 2017 = недели 2015 × 0.79 (§13)",
        "Год вперёд без скрытых данных: обучающий корпус — открытые недели 2015–2016, цели — 52 понедельника 2017, значения которых равны неделям 2015 с множителем 0.79 (без шума). Прогон идёт через ваш контур: история подаётся в поток, для каждой недели — пакет из 43 заданий, затем события недели прокси. MAE вашей модели сравнивается с полосой опорных моделей (proxy/band.json) по месту, а не с порогом скора.",
        "Ваша модель на прокси оказалась между naive_ma4 и ridge. Что это говорит о скрытой проверке и чего не говорит?",
        observed_from="2015-01-05",
        observed_until="2018-01-01",
        proxy="data/proxy: facts.csv, events.jsonl.gz, band.json",
    )
    sc.reset()
    sc.train_initial("a-proxy-1")
    feed_history(sc, ctx, "2015-01-05", "2017-01-01")
    sc.wait_boundary()
    sc.expect_status(received_total=192655, attributed_new=192655)
    first = bd.proxy_weeks()[0]
    sc.time(_iso(first), _iso(first))
    for k, week in enumerate(bd.proxy_weeks()):
        as_of = _iso(week)
        sc.batch_all(f"b-px-{k}", f"r-px-{k}", as_of, complete=False)
        sc.step(
            "collect",
            prefix=f"r-px-{k}",
            note="сохранённые value 43 заданий — в таблицу против фактов недели из proxy/facts.csv",
        )
        if k < bd.PROXY_WEEKS - 1:
            sc.step("feed_proxy", week=as_of, source="data/proxy/events.jsonl.gz")
            sc.step(
                "time",
                now=_iso(week + WEEK),
                closed_until=_iso(week + WEEK),
                note="факты недели прокси поданы до продвижения",
            )
    sc.time("2018-01-01", "2018-01-01")
    index = sc.step("expect_report", fields=["quality.by_version.<model>.<version>.n"])
    sc.expect(index, pairs=2236, note="n = 2236: 43 среза × 52 недели, все зрелые")
    index = sc.step("compare", with_="data/proxy/band.json")
    sc.expect(
        index,
        rule="место в полосе, не порог: MAE на прокси с порогом скора не сравнивается",
        band_proxy=ctx.band["windows"]["proxy"]["mae"],
    )
    sc.note(
        "Тест двух миров (самопроверка изоляции от будущего): повторите прогон, изменив факты одной недели прокси (feed_proxy с --scale 1.3 для недели k ≥ 10). Прогнозы недель ≤ k обязаны совпасть с первым прогоном байт-в-байт, MAE — различаться; иначе признаки читают будущее."
    )
    return sc


def build_all(ctx: Ctx) -> dict[str, Scenario]:
    out: dict[str, Scenario] = {}
    for builder in (
        demand,
        identity,
        closure,
        maturity,
        corpus_fixture,
        quality,
        drift,
        alerts,
        admission_scenario,
        retrain,
        launch_policy,
        retrain_disabled,
        batch_boundary,
        rollback,
        pause,
        model_unavailable,
        observability,
        proxy,
    ):
        sc = builder(ctx)
        out[sc.name] = sc
    return out
