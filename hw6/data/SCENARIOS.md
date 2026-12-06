# HW6. Открытые сценарии и локальные прогоны

Рабочая тетрадь по контракту `hw6-forecast-v1`: как подготовить вход, подать
корпус и наблюдать систему, как устроены курсовая схема признаков и курсные
кандидаты, что проверяет каждый класс поведения из TECHNICAL.md §17 и где
смотреть место своей модели в полосе опорных моделей. Классы собраны в
сценарии `data/scenarios/<имя>.json` с уже рассчитанными ожиданиями;
независимые значения — в `data/expected.json` (допуск `1e-9`). Читайте
сценарий, предсказывайте результат **до** просмотра ожидания, затем
запускайте и сверяйтесь.

Локальный PASS (в том числе `sh check.sh HW6`, который проверяет только
структуру) не заменяет серверный зачёт. Закрытая проверка меняет
идентификаторы, числа, даты и порядок доставки внутри объявленных правил; facts
допуска и кандидаты на сервере другие — локальные решения не переносимы,
переносится только работающий механизм.

## Содержание

1. [Вход и stage-каталоги](#вход-и-stage-каталоги)
2. [Как подавать и наблюдать](#как-подавать-и-наблюдать)
3. [Начальное обучение и активация](#начальное-обучение-и-активация)
4. [Курсовая схема признаков и курсные кандидаты](#курсовая-схема-признаков-и-курсные-кандидаты)
5. [Сценарии](#сценарии) — таблица классов и формат шагов
6. [Ожидания по классам](#ожидания-по-классам)
7. [Точки остановки](#точки-остановки)
8. [Политика запуска A–E и откат](#политика-запуска-ae-и-откат)
9. [Наблюдаемость: метрики, Prometheus, Grafana](#наблюдаемость-метрики-prometheus-grafana)
10. [Прокси: где ваша модель в полосе](#прокси-где-ваша-модель-в-полосе)
11. [Функциональная проба](#функциональная-проба)
12. [Runbook: где смотреть рубрику](#runbook-где-смотреть-рубрику)
13. [Виды отказов и что делать](#виды-отказов-и-что-делать)
14. [Чистый и повторный запуск](#чистый-и-повторный-запуск)

## Вход и stage-каталоги

`HW6_INPUT_DIR` — обучающий вход курса: `request.json`, `slices.json`,
`candidates/`, `train/events.jsonl` (суточные события §6 без шести недель
validation). `HW6_VALIDATION_DIR` — только `validation.json` (факты допуска):
он появляется после начального обучения, поэтому сервис, где курс исполняет
`train_entrypoint`, не должен его монтировать. В `compose.yaml`:

```yaml
volumes:
  - ${HW6_INPUT_DIR}:/input:ro
  - ${HW6_VALIDATION_DIR}:/validation:ro
environment:
  HW6_INPUT_DIR: /input
  HW6_VALIDATION_DIR: /validation
```

Локально оба каталога собирает `tools/stage_input.sh` (из `hw6/`):

```bash
sh data/tools/stage_input.sh /tmp/hw6-stage
export HW6_INPUT_DIR=/tmp/hw6-stage/input HW6_VALIDATION_DIR=/tmp/hw6-stage/validation
docker compose up -d --build            # без --wait: /health отдаёт 503 not_ready до активации версии
```

`request.json` (календарь и политика; `policy` перекрывает `config/policy.json`):
`observed_from` 2015-01-05, `observed_until` 2018-01-01, `train_from` =
`eval_from` = 2015-01-05, `reference_until` 2016-09-01; `policy`: `min_matured`
200, `quality_threshold` 4000, `delta` 300, `rollback_failures` 3,
`retrain_enabled` true. Числа читайте из файла, не зашивайте. Для сценариев с
другой политикой скопируйте stage-каталог и поправьте `policy` в его
`request.json` — `request.json.policy` важнее вашего `config/policy.json`.

## Как подавать и наблюдать

Команды — из `hw6/`. Наружу опубликован только `gateway:8080`; остальное —
через `docker compose exec`.

```sh
# чистая среда (обязательно перед сценарием с reset)
docker compose down -v --remove-orphans
docker compose up -d --build

# готовность к подаче: группа hw6-workers на обоих потоках
docker compose exec -T redis redis-cli XINFO GROUPS hw6:events
docker compose exec -T redis redis-cli XINFO GROUPS hw6:requests

# учебное время и статус (503 not_ready до первой активации — это /health, а не эти ручки)
curl -s -X POST localhost:8080/admin/time -H 'Content-Type: application/json' \
  -d '{"now":"2015-01-19","closed_until":"2015-01-05"}'
curl -s localhost:8080/stream/status
python3 data/tools/wait_boundary.py --last-event-id 1732000000000-0   # граница обработки (§7)

# события: одно поле payload; подача корпуса — feed_corpus.sh
docker compose exec -T redis redis-cli XADD hw6:events '*' payload \
  '{"event_id":"e-100","zone_id":237,"date":"2015-01-06","trip_count":100}'
sh data/feed_corpus.sh data/history/events.jsonl.gz --from 2015-01-05 --to 2016-09-26
sh data/feed_corpus.sh data/history/events.jsonl.gz --from 2016-09-05 --to 2016-10-31 --scale 4
sh data/feed_corpus.sh data/proxy/events.jsonl.gz --from 2017-01-02 --to 2017-01-09

# задания
curl -s -X POST localhost:8080/forecast -H 'Content-Type: application/json' \
  -d '{"request_id":"r-1","slice":"Zone 237: Upper East Side South","as_of":"2015-01-19"}'   # 202 queued
curl -s -X POST localhost:8080/forecast/batch -H 'Content-Type: application/json' \
  -d '{"items":[{"request_id":"r-2","slice":"Zone 237: Upper East Side South","as_of":"2015-01-19"}]}'
curl -s localhost:8080/forecasts/r-1
curl -s 'localhost:8080/facts?slice=Zone%20237%3A%20Upper%20East%20Side%20South&week=2015-01-05'

# курсные кандидаты: установка фикстуры, оценка, активация по evaluation_id
curl -s -X POST localhost:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"course-fixture","model_version":"1","activation_id":"a-fx-1"}'
curl -s -X POST localhost:8080/admin/evaluate -H 'Content-Type: application/json' \
  -d '{"model_name":"course-candidate","candidate_version":"2","evaluation_id":"ev-1"}'
curl -s -X POST localhost:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"course-candidate","model_version":"2","activation_id":"a-2","evaluation_id":"ev-1"}'

# версия, адреса компонентов, прямой вызов компонента
curl -s localhost:8080/model
curl -s localhost:8080/model/components
docker compose exec -T <handler-сервис> python -c "import json,urllib.request as u; print(u.urlopen(u.Request('http://<host:port из /model/components>/predict', data=json.dumps({'features':[0.0]*11}).encode(), headers={'Content-Type':'application/json'})).read().decode())"

# монитор, алерты, подтверждение
curl -s localhost:8080/monitor/report
curl -s localhost:8080/monitor/alerts
curl -s -X POST localhost:8080/monitor/alerts/<id>/ack
curl -s localhost:8080/stream/rejections?kind=event\&reason=conflict\&limit=10
curl -s localhost:8080/metrics | head

# переобучение, откат
curl -s -X POST localhost:8080/admin/retrain
curl -s -X POST localhost:8080/admin/rollback -H 'Content-Type: application/json' \
  -d '{"reason":"manual check","rollback_id":"rb-1"}'

# паузы
curl -s -X POST localhost:8080/admin/pause -H 'Content-Type: application/json' -d '{"point":"after_receive","kind":"event"}'
curl -s localhost:8080/admin/pause
curl -s -X POST localhost:8080/admin/resume

# отказ и восстановление обработчика; блокировка адреса версии
docker compose kill <handler-сервис> && docker compose start <handler-сервис>
# блокировка как на сервере — правило iptables в сетевом пространстве контейнера
# компонента (порт — из GET /model/components):
PID=$(docker compose ps -q <сервис-компонента>); sudo nsenter -t "$PID" -n iptables -I INPUT -p tcp --dport <port> -j REJECT
# режим drop (соединение висит): -j DROP вместо REJECT; снятие: -D вместо -I
```

Граница обработки (§7) достигнута, когда `last_event_id` и `last_request_id`
не меньше ID последней поданной записи каждого потока **и** `events_pending =
0` и `requests_pending = 0`. Один нулевой `XPENDING` границу не доказывает.
Задания подавайте после границы по событиям; время и закрытие двигайте только
на достигнутой границе, подав перед `closed_until = W` все события с `date < W`.

## Начальное обучение и активация

Артефактов в сдаче нет — начальную модель производит конвейер, его запускает
курс (на сервере) или вы (локально) в образе сервиса-обработчика, с
`HW6_INPUT_DIR`, `HW6_MODEL_OUT` и чистым `HW6_WORK_DIR` на том же томе:

```bash
cd hw6
ENTRY=$(python3 -c 'import json;print(json.load(open("manifest.json"))["train_entrypoint"])')
docker compose run --rm --no-deps -T \
  -e HW6_INPUT_DIR=/input -e HW6_MODEL_OUT=<каталог моделей в контейнере> \
  -e HW6_WORK_DIR=<staging на том же томе> \
  --entrypoint sh <сервис-обработчик или train_service> -c "$ENTRY"
```

Конвейер пишет в `<HW6_WORK_DIR>/<model_name>/<version>/` три файла
(`pipeline.joblib` или другой артефакт, `schema.json`, `manifest.json` с
обязательными `model_name`/`model_version` и хешами); система сверяет хеши и
публикует каталог в `HW6_MODEL_OUT` атомарно, запускает компонент версии и
регистрирует run в MLflow (эксперимент `hw6`). Затем — начальная активация
(`initial: true`, без `evaluation_id`; имя и версия — из `manifest.json`
артефакта, не из `hw6/manifest.json`):

```bash
curl -s -X POST localhost:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"<model_name>","model_version":"1","activation_id":"a-local-1","initial":true}'
curl -s localhost:8080/health      # 200 {"status":"ok", …} — только теперь
```

Повторная «начальная» активация при наличии активной версии → `409
candidate_not_admitted`. Теги run: `hw6.model_name`, `hw6.model_version`,
`hw6.window_from`, `hw6.window_until`, `hw6.mae_train`, `hw6.trigger`
(`auto|manual|probe`).

## Курсовая схема признаков и курсные кандидаты

Контрольные кандидаты (`data/candidates/`) система обслуживает тем же
протоколом `POST /predict {"features": [...]}`, что и вашу модель, но их
признаки считает **система** по нижеприведённым определениям из доступной
истории (при `evaluate` вектор берётся готовым из `validation.json`).
`D(w)` — недельный спрос среза за неделю `w` (сумма `trip_count` его зон с
`date` в `[w, w + 7)`); недели раньше `observed_from` и недели без событий
дают 0.

| Признак | Определение |
|---|---|
| `lag_k`, k ∈ {1, 2, 4, 8, 52} | `D(as_of − 7k дней)` |
| `ma_k`, k ∈ {4, 8, 52} | `(1/k) · Σ_{j=1..k} D(as_of − 7j дней)` |
| `week_sin` | `sin(2π · (isoweek(as_of) − 1) / 52)` — номер ISO-недели `as_of` |
| `week_cos` | `cos` того же угла |
| `trend` | `(as_of − 2015-01-05).days / 364` |

Порядок вектора — `schema.json.feature_order` (тот же, что в
`validation.json`). Пример: `Zone 237: Upper East Side South` на 2016-09-26 →
`[91700, 97890, 66575, 76600, 99882, 86098.75, 80525.0, 96323.442…, −0.99271,
−0.12054, 1.73077]`; фикстура отвечает `85814.214` (сценарий `corpus_fixture`
сверяет все 43 значения).

**Формат курсного кандидата.** Каждая версия `candidates/<model_name>/
<version>/` — три файла: `weights.json` = `{"bias": float, "coefficients":
[float × 11]}` в порядке `schema.json`; `schema.json` = `{"feature_order":
[…]}`; `manifest.json` — `model_name`, `model_version`, `files` с хешами.
Ответ компонента: `value = max(0, bias + Σ coefᵢ · xᵢ)`; иная размерность или
неизвестный признак → `409 incompatible_model`. На сервере проверка сама
раскладывает кандидатов в `models/<model_name>/<version>/` до старта; локально
сделайте это сами (шаг `install_candidates`). `candidates/manifest.json` —
доверенная запись ролей: `fixture` (единственная роль с активацией без
`evaluation_id`: обработчик сверяет пару имя/версия и SHA-256 файлов),
`suitable`, `unsuitable`.

Коэффициенты локальных кандидатов (ridge, λ = 25; `bias` = 0):

| Роль | Версия | `lag_1` | `lag_2` | `lag_4` | `lag_8` | `lag_52` | `ma_4` | `ma_8` | `ma_52` | MAE validation |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| fixture | `course-fixture/1` | 0.1637 | 0.1005 | 0.1261 | 0.0615 | 0.1994 | 0.1263 | 0.0847 | 0.1063 | 2631.406 |
| suitable | `course-candidate/2` | 0.4803 | 0 | 0 | 0 | 0.4599 | 0 | 0 | 0 | 2102.672 |
| unsuitable | `course-candidate/3` | 0.2603 | 0.1651 | 0.1987 | −0.0041 | 0 | 0.1977 | 0.1717 | −0.0082 | 3528.498 |

`week_sin`, `week_cos`, `trend` у всех трёх — 0 (аддитивные календарные
слагаемые в абсолютных поездках не масштабируются между срезами; схема
содержит их для вашего конвейера). MAE — на локальном `validation.json`
(`fact = реальный спрос + 750`).

## Сценарии

| Файл | Класс (§17) | Что проверяется |
|---|---|---|
| `demand.json` | недельный спрос (D1) | несколько зон в срезе, законный ноль, пограничные дни (воскресенье/понедельник), событие с датой > now, пустой срез → 0, `/facts` до и после закрытия |
| `identity.json` | повторы и конфликты (P1–P4) | duplicate, то же содержимое с новым ID, конфликт `event_id`, конфликт `daily_pair`, 8 форм `invalid_event`, исправленный повтор, «закрытие раньше конфликта пары»; задания: повтор, конфликт, `invalid_request`, 404 |
| `closure.json` | время и закрытие (H1–H3) | опоздавшее событие принято, сохранённый прогноз неизменен, закрытие необратимо, четыре нарушения monotонности → 400 |
| `maturity.json` | зрелость (M1–M2) | `now` прошёл, история не закрыта → `label: null`, `not_assessed`; позднее событие меняет спрос, но не прогноз; после закрытия — сумма; пустой срез → 0 |
| `corpus_fixture.json` | обслуживание фикстуры (serve) | реальная история до as_of, 43 значения фикстуры = её ответ на курсовых признаках (векторы `validation.json`); онлайн-MAE по фактам потока ≠ `mae_active` из `evaluate` |
| `quality.json` | качество по сохранённым (Q1) | две версии, MAE/RMSE по `value` на момент записи; до закрытия — `not_assessed`, `null`, не ноль |
| `drift.json` | сдвиг (S1) | эталон до заморозки, известное изменение (`--scale 4`), предварительное значение без алерта, `drift` + critical после закрытия окна |
| `alerts.json` | алерты | `input_quality` (границы 20 записей / 5 %, только при изменении времени), `event_conflict` (курсор, один новый алерт на серию), `stream_lag` при паузе, ack идемпотентен, 404 |
| `admission.json` | допуск (E1–E3) | admit/reject на числах validation, `evaluate` не меняет версию, идемпотентность `evaluation_id`, устаревшая оценка, граница `<=` на delta |
| `retrain.json` | переобучение, свой кандидат (T1, V1–V2) | run MLflow с тегами, артефакт с верными хешами, компонент новой версии отвечает, `activate` по `evaluation_id`, serve |
| `launch_policy.json` | политика запуска (R1–R6) | A–E и расхождение оконного/накопительного `n` на «плохих неделях» |
| `retrain_disabled.json` | отключённое переобучение | `retrain_enabled: false`: `retrain: null`, `reject/retrain_disabled`, активация без допуска → 409, инвариант скора |
| `batch_boundary.json` | граница пакета | два пакета подряд, версия первого валидного нового элемента, пауза + активация + рестарт посреди пакета, конфликт в начале пакета |
| `rollback.json` | откат (B1–B3) | `rollback_failures = 2`: серия отказов разных заданий, повтор не единица, успех сбрасывает, автоматический и ручной откат, идемпотентность `rollback_id` |
| `pause.json` | точки остановки (§16) | четыре точки: наблюдение до SIGKILL и результат после перезапуска на тех же томах |
| `model_unavailable.json` | недоступность модели | 202 всегда, задание ждёт, события обрабатываются, 503 только у синхронного `evaluate`, другая версия отвечает, один результат после восстановления |
| `observability.json` | наблюдаемость (G1) | `/metrics` согласован с отчётом, переход pending 1 → 0 виден в Prometheus, панели Grafana отвечают через datasource |
| `proxy.json` | порог скора (открытый аналог) | 52 недели прокси через ваш контур; место в полосе опорных моделей |

Формат файла: `name`, `class`, `description`, `question` (вопрос
самопроверки), `input` (границы из `request.json`), `steps` — операции:

- `reset` — чистая среда; `install_candidates` — разложить
  `data/candidates/<name>/<version>/` в `models/`; `train_initial` — начальное
  обучение и активация `initial: true`;
- `event` — `XADD` в `hw6:events` с полем `payload` (поле `outcome` — ожидаемый
  исход обработчика); `request` — задание (`via: http` → `POST /forecast`,
  `via: stream` — сырая запись в `hw6:requests`); `batch` — `POST
  /forecast/batch` с `batch_id` (43 задания по срезам записаны компактно:
  `request_ids` = `<prefix>-<i>`, срезы в порядке `slices.json`);
- `time` / `time_reject` — `POST /admin/time` (200 / 400 `invalid_request`);
- `feed` — `feed_corpus.sh` с диапазоном дат и множителем; `craft_week` —
  события недели из сохранённых прогнозов (`tools/week_events.py`), факты
  `demand = round(value) + error`;
- `wait_boundary` — граница обработки (§7); `wait_seconds`, `wait_failure`,
  `wait_streak`, `wait_rollback` — ожидание наблюдаемого условия;
- `pause` (`point`, для `after_receive` — `kind`), `expect_pause`, `resume`,
  `kill_restart` (SIGKILL обработчика и перезапуск на тех же томах),
  `block` / `unblock` адреса версии;
- `activate`, `evaluate`, `retrain`, `rollback`, `ack` — управление выпуском;
  `stage_copy` — копия stage-каталога с правкой `policy`;
- `expect_*` — проверяемые наблюдения: `expect_status` (счётчики
  `/stream/status`), `expect_facts`, `expect_forecast` / `expect_forecasts`,
  `expect_report` (пути полей `/monitor/report`), `expect_alerts`,
  `expect_model`, `expect_rejections`, `expect_http`, `expect_components`,
  `expect_metrics`, `prometheus_query`, `grafana`; `note` — пояснение.

Ожидания лежат прямо в шагах сценария и продублированы в `expected.json` по
номеру шага (`scenarios.<name>.expectations`). Значения прогнозов известны
только для курсных кандидатов; там, где работает ваша модель, ожидание
структурное (статус, версия, неизменность, диапазон MAE).

## Ожидания по классам

Общее исходное состояние чистой среды: `now = closed_until = 2015-01-05`,
счётчики нулевые, активной версии нет — задания `ok` ждут до активации.
Синтетические сценарии начинаются с `install_candidates` и установки
фикстуры (`course-fixture/1` без `evaluation_id`), поэтому их значения
детерминированы.

### demand — недельный спрос

1. `time` → `now=2015-01-19`, `closed_until=2015-01-05`; пятнадцать событий,
   все приняты (`attributed_new = 15`). Ноль (`trip_count = 0`) — законное
   событие; событие с датой 2015-02-20 > now принято.
2. `time` → `now=2015-02-09`, `closed_until=2015-02-02`: `/facts` —
   `Zone 237` неделя 2015-01-05 → 170 (100 + 70, воскресенье 01-11 входит),
   неделя 2015-01-12 → 40 (понедельник 01-12 — уже другая неделя);
   `Manhattan: Harlem` → 40 (4 зоны по 10); `Airports` неделя 2015-01-12 →
   6000; `Borough: Staten Island` → 5; `Manhattan: Islands` → 0 (пустой срез).
   Недели 2015-02-02 (30) и 2015-02-09 (50): `now ≥ week + 7`, но
   `closed_until` отстаёт → `matured: false`, `label: null`.
3. Неизвестный срез и `week` не понедельник → `400 invalid_request`.
4. `closed_until = 2015-02-23`: те же недели зрелые, `label = demand`.

### identity — повторы, конфликты, невалидные события

Порядок проверок фиксирован (§6): схема → идентичность → закрытие → суточная
пара → приём.

| Подача | Исход | Счётчики после |
|---|---|---|
| `e-100` (237, 01-06, 100) | accepted | `received_total 1, attributed_new 1` |
| `e-100` ещё раз | duplicate | `received_total 2, duplicates 1` |
| `e-101` — та же пара и счётчик, новый ID | accepted, спрос не растёт | `attributed_new 2`, спрос недели = 100 |
| `e-100` с `trip_count 101` | conflict, `detail = event_id` | `conflicts 1` |
| `e-102` — новый ID, та же пара, другой счётчик | conflict, `detail = daily_pair` | `conflicts 2` |
| восемь форм `invalid_event` | invalid_event ×8 | `invalid_events 8` |
| повтор невалидной записи | снова invalid_event | `invalid_events 9` |
| `e-200` исправленным содержимым | accepted — ID не фиксировался у отклонённых | `attributed_new 3` |
| `closed_until = 2015-01-13`, `e-105` (237, 01-06, 999) | **closed_past**, не daily_pair | `closed_past_rejected 1` |
| `e-103` (161, 01-02, 5) и его повтор, `e-104` (другой счётчик) | closed_past ×3 — закрытие необратимо | `closed_past_rejected 4` |

Задания: `r-id-1` → `ok`, значение фикстуры `35.266038` (лаги из событий
сценария); повтор того же payload — идемпотентен (`forecasts_written` 1);
`r-id-1` с другим `as_of` → `conflict` (`requests_conflict 1`), сохранённый
результат не меняется; новый ID с `as_of ≠ now`, без `slice`, с `as_of` не
понедельник, с неизвестным срезом → `invalid_request` ×4; неизвестный ID →
`404 forecast_not_found`. Курсор `conflicts + requests_conflict` ушёл вперёд
(2 + 1) → при следующем `GET /monitor/report` открывается `event_conflict`.

### closure — время, закрытие, опоздания

`r-c1` (Zone 237, 2015-01-12) сохранён; опоздавшее `e-c2` (01-07, 50; `date <
now`, но `≥ closed_until`) принято (`closed_past_rejected 0`), новый `r-c2` на
ту же неделю даёт другое значение, а `GET /forecasts/r-c1` байт-в-байт прежний
(§8: пересчёт после фиксации не выполняется). После `closed_until = 2015-01-12`
событие 01-08 отклоняется и повтором, и новым ID (`closed_past_rejected 4`).
Нарушения — `now` назад, `closed_until > now`, `now > observed_until`,
`closed_until` назад — дают `400 invalid_request`, время не меняется.

### maturity — зрелость меток

`r-m1` (Zone 237), `r-m2` (Airports, пустой срез → значение 0) на неделю
2015-01-12. При `now = 2015-01-19`, `closed_until = 2015-01-12`: `/facts` →
`demand 0, matured false, label null`; отчёт → `labels {matured 0, immature 2}`,
`quality` версии: `n 0, mae null, status not_assessed`. Позднее `e-m1`
(01-13, 300) меняет спрос на 300, метка всё ещё не зрелая, прогноз прежний.
После `closed_until = 2015-01-19`: `label 300`; качество `n 2, mae 139.604388,
rmse 197.430419, status insufficient_data` (2 < 200); метка пустого среза — 0.
Одного условия по `now` недостаточно: до закрытия метка не участвует в оценке
и не обнуляется.

### corpus_fixture — фикстура на реальной истории

История до 2016-09-26 (166 950 событий), `now = closed_until = 2016-09-26`,
фикстура установлена. Пакет `r-fx-<i>` (43 среза): `value` = ответ фикстуры на
курсовых признаках недели — те же векторы, что в `validation.json`
(`r-fx-0` → 85814.214, `r-fx-30` → 97449.825, `r-fx-42` → 32257.763; допуск
`1e-9`). Расхождение означает, что ваша система иначе считает курсовую схему
(лага, скользящие средние, недели до `observed_from` = 0). После подачи
реальной недели и закрытия: `quality` фикстуры `n 43, mae 3430.192159` — по
фактам потока (реальный спрос 98 044 для Zone 237), тогда как `mae_active` той
же фикстуры в `evaluate` — 2631.405784 (факты `validation.json` со сдвигом
+750: 98 794). Разные числа по построению.

### quality — две версии

Неделя A (2016-09-26) обслуживана фикстурой, затем факты недели собраны из
сохранённых значений с ошибкой 5000 (`craft_week`), подходящий кандидат
допущен и активирован по `evaluation_id`, неделя B (2016-10-03) обслуживана
кандидатом (`craft_week` с ошибкой 1000). До закрытия: `labels {matured 0,
immature 86}`, обе версии `n 0, mae null, status not_assessed`. После
`closed_until = 2016-10-10`: `course-fixture/1` — `n 43, mae 5000.058799`;
`course-candidate/2` — `n 43, mae 999.927155`; обе `insufficient_data` (43 <
200); `forecasts.by_version` — счётчики, средние и гистограммы прогнозов.
Каждая версия оценивается по своим сохранённым `value`, смена версии задним
числом ничего не переписывает.

### drift — сдвиг и заморозка

1. История до 2016-09-05, `now = 2016-09-05`, `closed_until = 2016-08-29`:
   эталон `n 516`, текущее `n 516`, `statistic 0.013566`, `frozen false`,
   статус `ok`, алерта нет.
2. Восемь недель 2016-09-05 … 2016-10-24 поданы с `--scale 4`; `now =
   2016-10-31`, `closed_until = 2016-10-27`: `statistic 0.234496 ≥ 0.20`,
   `frozen true`, но последняя неделя окна не закрыта → статус `ok`, алерта
   нет (значение предварительное).
3. `closed_until = 2016-10-31`: статус `drift`, алерт `drift` critical.
   Контрпример «сдвиг ≠ потеря качества»: зрелых меток нет (`quality` пуст) —
   сдвиг долей фактического спроса ничего не говорит о качестве модели.

### alerts — окна, курсоры, подтверждения

1. 10 записей (5 невалидных, 50 %): окна `received < 20` — после изменения
   времени алерта нет. 19 + 1 = 20 записей (ровно 5 %): отчёт показывает окно
   `since_last_advance {received 20, invalid_events 1}`, но `GET
   /monitor/report` алерт не открывает; открывает успешное изменение времени —
   затем окно сброшено (`{0, 0}`). 23 + 1 (4.2 %) — алерта нет.
2. `ack` возвращает `status: acknowledged` и `acked_at`; повтор — тот же
   `acked_at`; неизвестный `id` → `404 alert_not_found`.
3. `event_conflict`: курсор ушёл (1 конфликт) → алерт при следующем отчёте;
   после ack три конфликта между проверками → ровно один новый алерт.
4. `stream_lag`: пауза `after_receive(event)`, запись ждёт ≥ 125 с →
   `oldest_pending_idle_seconds ≥ 120`, алерт warning (пауза не делает его
   ложным); после `resume` pending 0, запись обработана один раз.

### admission — обе ветви и граница

Фикстура активирована без `evaluation_id`; повторная «начальная» активация и
активация `suitable` с `initial: true` → `409 candidate_not_admitted`.

| Оценка | `mae_candidate` | `mae_active` | `delta` | Решение |
|---|---:|---:|---:|---|
| `course-candidate/2` (suitable), `ev-1` | 2102.671826 | 2631.405784 | 300 | **admit** |
| `course-candidate/3` (unsuitable), `ev-2` | 3528.497890 | 2631.405784 | 300 | **reject**, `delta_not_met` |
| `ev-1` повтор тем же payload | 2102.671826 | 2631.405784 | 300 | то же решение |
| `ev-1` с другим `candidate_version` | — | — | — | `409 conflict` |
| несуществующая версия `9` | — | — | — | `404 model_not_found` |

`evaluate` не меняет активную версию (`GET /model` — фикстура;
`last_evaluation` обновляется). Активация `course-candidate/2` по `ev-1` →
`200`, `state_id`; повтор того же `activation_id` — тот же `state_id`; тот же
`activation_id` с другим payload → `409 conflict`; активация неподходящего по
`ev-2` → `409 candidate_not_admitted`. Устаревание: после возврата на фикстуру
(`a-fx-3`) активация по `ev-1` → `409 candidate_not_admitted`; свежая `ev-3`
снова допускает. Граница `<=`: `delta_edge = mae_active − mae_candidate =
528.733958183725`; в копии stage-каталога `delta = delta_edge` → admit,
`delta_edge + 1e-6` → reject (`delta_not_met`), `delta_edge − 1e-6` → admit.
Решение с `<` вместо `<=` падает на первом случае.

Прямой вызов компонента фикстуры с вектором записи 0 `validation.json` →
`value 85814.214` (шаг 6 `predict_direct`, тот же вектор, что `r-fx-0`); вектор
длины 10 → `409 incompatible_model`.

### retrain — настоящее переобучение

`POST /admin/retrain` → `200` с полями `run_id`, `model_name`,
`candidate_version`, `evaluation_id`, `decision`, `reason`; в MLflow ровно
один новый run эксперимента `hw6` с тегами версии и `hw6.trigger = manual`;
`models/<name>/<version>/` — три файла, хеши совпадают с `manifest.json`;
`GET /model/components` содержит новую версию, два прямых вызова дают равные
значения (`1e-9`, ≥ 0); активная версия не изменилась. При `admit` —
`activate` по `evaluation_id`, пять заданий обслужены новой версией; честный
`reject` допустим.

### launch_policy — A–E и расхождение n

Пять недель W0 = 2015-01-05 … W4 = 2015-02-02: пакет 43 заданий, факты из
сохранённых значений с ошибкой 5000 (`tools/week_events.py --error 5000 | sh
data/feed_corpus.sh --stdin`), продвижение `now = closed_until = W_{k+1}`.
MAE ≈ 5000 ± 0.5 независимо от модели.

| Продвижение | Зрелых накопительно | Ожидание |
|---|---:|---|
| W1 … W4 | 43, 86, 129, 172 (< 200) | `retrain: null` (C), `status insufficient_data`, алерта `quality` нет |
| W5 | 215 | авто-запуск: `retrain` — объект, run MLflow с `hw6.trigger = auto` (A), `status degraded`, алерт `quality` открыт |
| то же время W5 ещё раз | 215 | `retrain: null` (E) — окно не изменилось |
| `now = W15`, `closed_until = W5` | 215, в окне `[now − 90, now)` — 86 | `retrain: null` (R6), алерт `quality` всё ещё открыт |

Триггер считает **оконное** n (зрелые с `as_of` в `[now − 90, now)`), алерт
`quality` — накопительные n и MAE: расхождение 215/86 — открытый сценарий.
B и D — в копиях состояния: `quality_threshold = 6000` (B: зрелых ≥ 200, MAE
5000 < 6000 → запуска нет, алерта нет); после `drift.json` (алерт `drift`
открыт) пять «хороших» недель (`--error 0`, MAE ≈ 0.2 < 4000) → `retrain: null`
на каждом продвижении (D). Триггер «ИЛИ» падает на B/D, «retrain по drift» — на D.

### retrain_disabled — инвариант скора

Копия stage-каталога с `retrain_enabled: false`. Пять плохих недель: `retrain`
ответа `/admin/time` всегда `null`; `POST /admin/retrain` → `200 {decision:
reject, reason: retrain_disabled}`, остальные поля `null`; нового run в MLflow
и новой версии в `models/` нет; активация с `initial: true` при активной версии
→ `409 candidate_not_admitted`; версия и хеши артефакта неизменны.

### batch_boundary — граница пакета

Пакет `b-1` (два задания) — фикстура. Пауза `after_choice_write`; пакет
`b-2`: `[r-b1-1 (повтор, ok), r-b1-1 с другим as_of (conflict), r-b2-1, r-b2-2,
r-b2-3 (новые)]` — ответ `202` со статусами `ok, conflict, queued, queued,
queued`, `batch_id = b-2`. Пауза сработала на `r-b2-1` (первый **валидный
новый** элемент; повторы и конфликты версию не фиксируют), `detail` называет
`request_id`, `model_name`, `model_version` выбора и срез. Активация
`course-candidate/2` между элементами, SIGKILL обработчика, перезапуск: все три
новых элемента `b-2` завершены **фикстурой** (версия первого валидного нового
элемента), `requests_conflict 1`, `forecasts_written 5`; пакет `b-3` — уже
кандидатом. Записи пакета в `hw6:requests` несут поле `batch_id` вне `payload`
(`XRANGE hw6:requests - + | grep batch_id`), одиночные — нет.

### rollback — серия отказов и откат (rollback_failures = 2)

Копия stage-каталога с `rollback_failures: 2`. Активирован `course-candidate/2`
(предыдущая — фикстура). Откат без прежней версии до этого → `409
no_previous_version`. Блокировка адреса кандидата (reject):

| Действие | `failure_streak` | Активна | Примечание |
|---|---:|---|---|
| `r-rb-1` (ошибка вызова) | 1 | candidate/2 | `r-rb-1` pending, фиктивного прогноза нет |
| повтор `r-rb-1` | 1 | candidate/2 | повтор отказавшего задания — не единица |
| `r-rb-2` | 2 | **fixture/1** | автоматический откат ровно на N-м отказе: `last_rollback.kind = automatic`, `from` candidate/2 → `to` fixture/1 |
| разблокировка | — | fixture/1 | `r-rb-1`, `r-rb-2` завершились с сохранённым выбором (candidate/2); новое `r-rb-3` — фикстурой |
| блокировка фикстуры, `r-rb-4` | 1 | fixture/1 | после разблокировки `r-rb-4` завершён, серия 0 (успех сбрасывает) |
| снова блокировка, `r-rb-5`, `r-rb-6` | 2 | fixture/1 | откат **не** сработал: после отката автоматический откат не вооружён |

Ручной: `rollback_id = rb-1` → переключение на текущую `previous_version`
(кандидат), `kind = manual`; тот же `rollback_id` и payload — сохранённый
результат без переключения; тот же `rollback_id` с другой причиной → `409
conflict`; новый `rb-2` — новое переключение (обратно на фикстуру). С
`rollback_failures = 3` та же серия откатывает ровно на третьем отказе.

### model_unavailable — недоступность модели

Адрес фикстуры заблокирован (drop): `POST /forecast` и `/forecast/batch` →
`202`; `GET /forecasts/r-u1` → `pending`, `requests_pending ≥ 1`,
`forecasts_written 0`; событие обрабатывается (`events_pending 0`);
`GET /model`, `/stream/status`, `/monitor/report`, `POST /admin/time` → 200;
`POST /admin/evaluate` → `503 model_unavailable` (единственный). После
активации кандидата новое `r-u4` обслужено им (`2.401534`), `r-u1` и `r-u3`
ждут заблокированную фикстуру (`requests_pending 2`). После разблокировки —
ровно один результат каждому с сохранённым выбором (`r-u3` → `1.039561`,
`forecasts_written 3`, `requests_pending 0`).

## Точки остановки

Каждый блок `pause.json` начинается с `reset` и установки фикстуры.
`pause` → подача записи → `expect_pause` (`GET /admin/pause` получил
`paused_at`) → наблюдение через API → `kill_restart` (SIGKILL обработчика,
перезапуск на тех же томах) → граница → контроль отсутствия потерь и дублей.

| Точка | Что видно до kill | Что после перезапуска |
|---|---|---|
| `after_receive` (event) | запись в `XPENDING`, `events_pending = 1`, состояние не изменено (`received_total 0`) | `received_total 1, attributed_new 1, duplicates 0`; спрос ровно 20 |
| `after_state_write` (event) | запись в `XPENDING`, счётчики уже обновлены (`received_total 1, attributed_new 1`) | то же без удвоения: `attributed_new 1`, спрос ровно 20 |
| `after_choice_write` (forecast) | выбор сохранён: `GET /forecasts/r-rec3` → `pending`, `requests_pending 1`, `forecasts_written 0` | `ok` с зафиксированным выбором (фикстура), `forecasts_written 1`, `requests_pending 0` |
| `after_result_write_before_ack` | прогноз уже читается (полный JSON, 200), `requests_pending 1` | результат байт-в-байт прежний, `forecasts_written 1`, `requests_pending 0` |

`detail` паузы: `id` записи потока, `event_id`/`request_id` (одно из них
`null`); для `after_choice_write` — также `model_name`, `model_version` выбора
и `slice`; признаки не раскрываются. `armed` паузы в памяти и перезапуск не
переживает: после рестарта обработчик продолжает поток обычно.

## Политика запуска A–E и откат

См. `launch_policy` и `rollback` выше. Правила: триггер — успешное
`POST /admin/time`, изменившее время, **и** зрелых ≥ `min_matured` в окне
`[now − 90, now)` по `as_of`, **и** накопительная MAE действующей >
`quality_threshold`; открытый `input_quality` запуск не блокирует (диагноз
данных — задача оператора). Откат: `rollback_failures` отказов **разных**
заданий подряд; успех между отказами и активация сбрасывают серию;
автоматический откат вооружается явной активацией и срабатывает один раз.

## Наблюдаемость: метрики, Prometheus, Grafana

`GET /metrics` — Prometheus exposition; имена и словари меток фиксированы:

```text
hw6_events_total{kind}            counter   kind ∈ {accepted, invalid_event, conflict, closed_past, duplicate}
hw6_forecasts_total{model_name,version}   counter   сохранённые прогнозы
hw6_forecast_value{slice,model_name,version}  histogram  buckets le = 0, 1000, 10000, 50000, +Inf
hw6_quality_mae{model_name,version}  gauge   нет series при not_assessed (не NaN, не 0)
hw6_drift_statistic              gauge     нет series при statistic = null
hw6_pending{stream}              gauge     stream ∈ {events, requests}
hw6_alerts_open{kind}            gauge     пять видов алертов
```

`accepted` = `attributed_new`. `sum(hw6_events_total)` = `received_total`.
Минимальный Grafana dashboard — панели спроса по срезам, MAE по версиям,
сдвига, здоровья потока и алертов — поставляется вами (`prometheus.yml`,
`grafana/dashboard.json`; в стартере — пример, который вы дополняете).
Сценарий `observability.json`: после трёх событий и одного прогноза
`sum(hw6_events_total) = 3`, `sum(hw6_events_total{kind="accepted"}) = 1`,
`sum(hw6_forecasts_total) = 1`, `sum(hw6_forecast_value_count) = 1`; задание,
задержанное в `after_receive`, видно в Prometheus после scrape как
`sum(hw6_pending{stream="requests"}) = 1` и возвращается к 0; пять
provisioned панелей отвечают через datasource, а не статикой:

```sh
docker compose exec -T prometheus wget -qO- 'http://127.0.0.1:9090/api/v1/query?query=sum(hw6_pending%7Bstream%3D%22requests%22%7D)'
docker compose exec -T grafana curl -s 'http://127.0.0.1:3000/api/dashboards/uid/hw6-forecast'   # панель: targets[].expr
```

## Прокси: где ваша модель в полосе

MAE опорных моделей на скрытом проверочном корпусе не публикуются. Ориентир —
открытый прокси: «год вперёд» без скрытых данных. Цели — 52 понедельника 2017
(2017-01-02 … 2017-12-25), `fact(срез, w) = round(0.79 · D(срез, w − 728
дней))` — недели 2015 с множителем 0.79, без добавленного шума; обучающий
корпус — открытые недели 2015–2016; лаги внутри 2017 читают уже раскрытые
недели прокси. Пакет `data/proxy/`: `facts.csv` (52 × 43), `events.jsonl.gz`
(события прокси для подачи в поток), `band.json`.

**Прогон через ваш контур** (`proxy.json`): чистая среда, начальная модель,
история 2015-01-05 … 2016-12-31 (`feed_corpus.sh --from 2015-01-05 --to
2017-01-01`, 192 655 событий), затем для каждой недели k: `time now =
closed_until = W_k`, пакет из 43 заданий на `as_of = W_k`, чтение `value`,
подача событий недели прокси (`feed_corpus.sh data/proxy/events.jsonl.gz
--from W_k --to W_k+7`). В конце `now = closed_until = 2018-01-01`: n = 2236
зрелых пар. MAE вашей модели — по этим 2236 парам против `facts.csv`.

**Полоса опорных моделей** (MAE, поездок в неделю на срез; определения — в
`band.json` и `data/README.md`):

| Модель | Прокси, 52 недели | Рекомендуемый тест, 6 недель | Случайный сплит, 19 недель |
|---|---:|---:|---:|
| `ridge` | 2,454.8 | 1,863.9 | 3,038.6 |
| `ens_ridge_lag52_zero_seasonal` | 2,914.0 | 3,401.4 | 15,911.8 |
| `naive_ma4` | 3,046.3 | 2,202.1 | 3,511.7 |
| `naive_last` | 3,284.1 | 2,043.4 | 3,228.4 |
| `hgb` | 3,972.5 | 2,098.0 | 2,727.7 |
| `ens_ridge_seasonal` | 4,140.0 | 3,809.3 | 15,911.8 |
| `ridge_lag52_zero` | 5,159.1 | 2,034.4 | 3,038.6 |
| `seasonal_prior` | 5,302.2 | 4,130.1 | 30,127.5 |
| `hgb_lag52_zero` | 6,047.4 | 2,064.0 | 2,727.7 |
| `seasonal_naive` | 7,279.0 | 6,857.9 | 31,156.0 |
| `const_slice_median` | 10,696.4 | 5,768.8 | 5,257.6 |
| `const_global_median` | 21,764.5 | 23,479.9 | 25,273.1 |

Три окна — одно и то же семейство на разных оценках: прокси (обучение на
2015–2016, цели — недели 2015 × 0.79), рекомендуемый тест (6 недель 2016-09-26
… 2016-10-31, реальные факты; обучение без этих недель), случайный сплит 20 %
открытых недель (seed 0; обучение на остальных, лаги читают всю таблицу —
«лёгкая самопроверка»). На случайном сплите hgb и наивные модели выглядят
не хуже ridge; на проксе они расходятся в разы — это и есть ловушка лёгкой
самопроверки (наблюдение, не гарантия: числа — по опорным моделям, не по
вашей).

**Правило интерпретации.** Прокси — ориентир, а не порог: смотрите **место**
своей модели в полосе, а не абсолютное число; MAE на прокси с порогом скора
не сравнивается. Порядок опорных моделей на прокси совпадает с их порядком на
скрытой проверке (объявление курса по аудиту; числа скрытой проверки не
публикуются). Вердикты семейств на скрытой проверке: проходят трендовые
модели — тренд, сезонность и лаги; не проходят наивные, константы, модели без
экстраполяции тренда и модели с испорченным лагом 52 (`hgb`, `ridge_lag52_zero`
— «разумные, но не проходящие»). В полосе 97 целей: 7 первых недель 2015
служат только историей для лагов; лаг 52 отсутствует у недель 2015 (44 цели
без лага) — прокси воспроизводит ситуацию отсутствующего лага 52.

**Тест двух миров** (самопроверка изоляции от будущего, вход в зачётную
проверку): повторите прогон, изменив факты одной недели прокси (`feed_corpus.sh
data/proxy/events.jsonl.gz --from W_k --to W_k+7 --scale 1.3` для k ≥ 10).
Прогнозы недель ≤ k обязаны совпасть с первым прогоном байт-в-байт, метки
недели k — различаться. Иначе признаки читают будущее.

## Функциональная проба

Проба идёт на зачётном пути — на том же конвейере и артефакте, что обслуживает
скор (§11, §13): копия файла и заглушка отвергаются, модель без fit допустима
как ориентир, но зачётный прогноз обслуживает прошедший пробу артефакт.
Курс трижды исполняет `train_entrypoint` в чистых каталогах: (A) на
обучающем корпусе как есть; (B) на корпусе, где все `trip_count` умножены на
1.5; (C) на корпусе, где `trip_count` зон первой половины срезов (в порядке
`slices.json`) умножены на 1.5, остальных — на 0.5. Затем на нескольких
скрытых реальных векторах курсовой схемы (не менее пяти, разные срезы):

```text
change_c(v) = |value_c(v) − value_A(v)| / max(value_A(v), 1000)
проба пройдена, если change_c(v) ≥ 0.05 на ≥ 4 из 5 векторов для обоих изменений
```

Знаменатель `max(value_A, 1000)` задаёт правило для прогнозов около нуля:
абсолютное изменение ≥ 50 поездок. Порог 0.05 — объявленная предварительная
величина (§19: калибруется курсом до выдачи); формула и структура правила —
как здесь. Одного порога 1e-6 недостаточно: prior с малой обучаемой добавкой
проходил бы формально. Самопроверка локально: соберите два изменённых корпуса
(`zcat data/train/events.jsonl.gz | python3 -c '…'`), обучите на каждом в
чистом каталоге и сравните ответы на нескольких векторах из `validation.json`.

## Runbook: где смотреть рубрику

`hw6/runbook.md` — обязательный артефакт; проверяет агент-валидатор по
рубрике. Материалы — в `hw6/data/runbook/` (файлы курса, не изменять):

| Файл | Что это |
|---|---|
| `runbook/RUBRIC.md` | девять критериев R1–R9 и самодостаточная таблица «вид алерта → что доказывает и чего нет → что проверить → что делать» |
| `runbook/VALIDATOR.md` | снимки состояния, промпт валидатора, схема ответа, как код считает критерии, вердикт, три прогона большинством, апелляция |
| `runbook/pairs/pair-1.json`, `pair-2.json`, `pair-3.json` | три учебные пары снимков с ожидаемым действием и эталонным рассуждением |
| `runbook/selfcheck.py` | детерминированная самопроверка структуры `runbook.md` по учебным парам (stdlib, без модели) |

Учебный прогон — до сдачи, из корня репозитория:

```bash
python3 hw6/data/runbook/selfcheck.py hw6/runbook.md
```

Зачётные пары — свежие, иной формы и с другими числами; снимки и эталоны
скрыты. Самопроверка необходима, но не достаточна: безусловная реакция «вид →
действие» проходит её и отклоняется валидатором (R7).

## Виды отказов и что делать

| Отказ | Наблюдение | Действие |
|---|---|---|
| `invalid_event` | запись в `/stream/rejections`, `invalid_events` растёт | найдите запись по `id` журнала (`XRANGE hw6:events <id> <id>`); исправленная отправка с тем же `event_id` обрабатывается заново (ID не фиксировался у отклонённых) |
| `conflict`, `detail = event_id` | известный ID, другое содержимое | нужно новое содержимое подать с новым `event_id` |
| `conflict`, `detail = daily_pair` | новый ID, та же пара `(zone_id, date)`, другой `trip_count` | изменение принятой суточной суммы в прогоне не допускается; данные этого дня не войдут в состояние |
| `closed_past` | `closed_past_rejected` растёт | необратимо: `closed_until` монотонно не убывает, повтор снова даёт `closed_past` |
| `invalid_request` (задание) | `requests_invalid` растёт, журнал `kind = request` | новый ID с `as_of ≠ now` или неверной схемой; для новой недели дождитесь `now` |
| потерянная запись | `XPENDING` не пуст после перезапуска | обработчик обязан забирать записи прежнего потребителя (`XAUTOCLAIM`/`XPENDING` + `XCLAIM`); проверьте журналы и повторите прогон |

Биннинг — общий модуль, но границы разные: сдвиг (§10) считает доли
**фактического** спроса по интервалам `[0]`, `[1–999]`, `[1000–9999]`,
`[10000–49999]`, `[50000+]`; гистограмма прогнозов (§12) — значения прогнозов
по `[0]`, `(0–1000]`, `(1000–10000]`, `(10000–50000]`, `(50000+]` (накопительные
`le`: 0, 1000, 10000, 50000). Доли — `k/n`; при `n = 0` — пять нулей, а
`statistic = null`.

## Чистый и повторный запуск

- Чистая среда: `docker compose down -v --remove-orphans && docker compose up
  -d --build`, затем начальное обучение и активация. Начальные `now`/
  `closed_until` применяются только к чистой среде (§1).
- Повторный запуск **без** `-v` сохраняет тома: проверьте, что уцелели
  `now`/`closed_until`, идентичность событий (повторная подача того же payload
  даёт `duplicate`, а не второе применение), зафиксированные выборы заданий,
  сохранённые прогнозы, зрелые метки, активная версия и `last_evaluation`,
  алерты и подтверждения, счётчики.
- `sh check.sh HW6` проверяет структуру проекта (файлы §1, `manifest.json`,
  `config/policy.json`, пустой `models/`, неизменённый `data/slices.json`,
  compose-границы, если доступен Docker) и не запускает сценарии: сценарии
  прогоняйте вручную по этому файлу.
