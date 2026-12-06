"""Локальная проверка HW6 (``sh check.sh HW6`` из корня репозитория).

Статическая проверка границ контракта ``hw6-forecast-v1`` до запуска стека.
Скрипт не импортирует код студента, не подаёт сценарии и не заменяет
серверную проверку (там — сценарии всех классов, порог скора и валидатор
runbook). Что проверяется здесь:

- C1  курсовые данные: ``data/slices.json`` байт-в-байт равен нарезке курса;
      остальные файлы ``data/`` сверяются с ``data/sha256sums.txt``;
- C2  обязательные файлы проекта (TECHNICAL.md §1): ``compose.yaml``,
      ``manifest.json``, ``config/policy.json`` с четырьмя полями,
      ``runbook.md``, ``README.md``, ``requirements.lock``, ``versions.json``,
      пустой ``models/``, ``prometheus.yml`` и ``grafana/dashboard.json``;
- C3  ``manifest.json`` по §1: транспорт, сервисы-обработчики, блоки
      mlflow/prometheus/grafana/gateway, адресация версий, ``train_entrypoint``;
- C4  отрендеренный ``docker compose config`` (если Docker доступен): только
      ``gateway`` публикует порт и это 8080, healthcheck у входа, Redis и
      обработчиков, доверенные каталоги смонтированы read-only, остальное
      внутри проекта — read-only, кроме ``models/``;
- C5  Grafana dashboard: панели по пяти обязательным семействам метрик.

Код выхода: 0 — PASS, 1 — FAIL, 2 — системная ошибка (сам скрипт).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
POLICY_FIELDS = ("min_matured", "quality_threshold", "delta", "rollback_failures")
TRANSPORT = {
    "events_stream": "hw6:events",
    "requests_stream": "hw6:requests",
    "consumer_group": "hw6-workers",
    "payload_field": "payload",
}
COURSE_SLICES_SHA256 = (
    "2f7c309c51a446a5957ec7ad53b73e3f5efd5f172473c72b4525e489bf3d1482"
)
MANIFEST_BLOCKS = ("mlflow", "prometheus", "grafana", "gateway")
PANEL_FAMILIES = {
    "спрос": ("hw6_forecast_value", "hw6_forecasts_total"),
    "MAE": ("hw6_quality_mae",),
    "сдвиг": ("hw6_drift_statistic",),
    "поток": ("hw6_pending",),
    "алерты": ("hw6_alerts_open",),
}
KEEP_FILES = frozenset({".gitkeep", ".keep"})
FORBIDDEN_SERVICE_OPTIONS = (
    "container_name",
    "privileged",
    "network_mode",
    "pid",
    "ipc",
    "uts",
    "cap_add",
    "devices",
    "userns_mode",
    "volumes_from",
)
_HEXDIGEST = re.compile(r"^[0-9a-f]{64}$")
_DIGEST_PIN = re.compile(r"@sha256:[0-9a-f]{64}$")


class Report:
    def __init__(self) -> None:
        self.failed = False

    def passed(self, code: str, message: str) -> None:
        print("PASS " + code + ": " + message)

    def failed_one(self, code: str, message: str) -> None:
        self.failed = True
        print("FAIL " + code + ": " + message, file=sys.stderr)

    def skip(self, code: str, message: str) -> None:
        print("SKIP " + code + ": " + message)

    def warn(self, message: str) -> None:
        print("WARN: " + message, file=sys.stderr)


def _sha256(path: Path) -> str | None:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return None


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def check_course_data(report: Report) -> None:
    """C1: курсовая нарезка и файлы data/ не изменены."""
    slices = DATA / "slices.json"
    if not slices.is_file():
        report.failed_one(
            "C1", "data/slices.json отсутствует: восстановите файл из стартера"
        )
        return
    digest = _sha256(slices)
    if digest != COURSE_SLICES_SHA256:
        report.failed_one(
            "C1",
            "data/slices.json изменён: ожидался sha256 "
            + COURSE_SLICES_SHA256[:16]
            + "…, "
            "получен " + str(digest)[:16] + "…; восстановите файл из стартера "
            "(проверка монтирует собственную копию и отвергает изменённую нарезку)",
        )
        return
    try:
        document = _load_json(slices)
        count = len(document["slices"]) if isinstance(document, dict) else -1
    except (OSError, ValueError, KeyError, TypeError):
        count = -1
    if count != 43:
        report.failed_one(
            "C1", "data/slices.json должен содержать 43 среза, получено " + str(count)
        )
        return
    report.passed(
        "C1",
        "data/slices.json — курсовая нарезка, 43 среза, байт-в-байт как в стартере",
    )
    sums = DATA / "sha256sums.txt"
    if not sums.is_file():
        report.warn("data/sha256sums.txt отсутствует: остальные файлы data/ не сверены")
        return
    changed: list[str] = []
    for line in sums.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        digest, _, name = line.partition("  ")
        path = DATA / name
        actual = _sha256(path)
        if actual is None:
            changed.append(name + " (отсутствует)")
        elif actual != digest:
            changed.append(name)
    if changed:
        report.warn(
            "изменены или удалены файлы курса в data/: "
            + ", ".join(changed)
            + "; сервер использует собственную копию, но локальные сценарии и "
            "ожидания будут расходиться — восстановите файлы из стартера"
        )
    else:
        report.passed("C1b", "файлы data/ совпадают с data/sha256sums.txt")


def check_tree(report: Report) -> bool:
    """C2: обязательные файлы §1. Возвращает True, когда manifest и compose на месте."""
    pristine = (
        not (ROOT / "compose.yaml").is_file() and not (ROOT / "manifest.json").is_file()
    )
    for relative in (
        "compose.yaml",
        "manifest.json",
        "README.md",
        "runbook.md",
        "requirements.lock",
        "versions.json",
    ):
        if not (ROOT / relative).is_file():
            report.failed_one(
                "C2",
                "отсутствует hw6/" + relative + ": создайте его по TECHNICAL.md §1",
            )
    for relative in ("config/policy.json", "prometheus.yml", "grafana/dashboard.json"):
        if not (ROOT / relative).is_file():
            report.failed_one(
                "C2",
                "отсутствует hw6/"
                + relative
                + ": "
                + (
                    "политика переобучения (§11)"
                    if relative.startswith("config")
                    else "обязательная часть зачёта — наблюдаемость (§12)"
                ),
            )
    runbook = ROOT / "runbook.md"
    if (
        runbook.is_file()
        and not runbook.read_text(encoding="utf-8", errors="replace").strip()
    ):
        report.failed_one("C2", "hw6/runbook.md пуст: обязательный артефакт (§12)")
    lock = ROOT / "requirements.lock"
    if (
        lock.is_file()
        and not lock.read_text(encoding="utf-8", errors="replace").strip()
    ):
        report.failed_one(
            "C2", "hw6/requirements.lock пуст: закрепите зависимости (pip freeze)"
        )
    versions = ROOT / "versions.json"
    if versions.is_file():
        try:
            if not isinstance(_load_json(versions), dict):
                raise ValueError
        except (OSError, ValueError):
            report.failed_one(
                "C2",
                "hw6/versions.json не является JSON-объектом: не изменяйте файл курса",
            )
    models = ROOT / "models"
    if not models.is_dir():
        report.failed_one(
            "C2",
            "hw6/models/ отсутствует: каталог должен быть пустым (артефакты производит курс)",
        )
    else:
        extra = sorted(
            str(p.relative_to(ROOT))
            for p in models.rglob("*")
            if p.is_file() and p.name not in KEEP_FILES
        )
        if extra:
            report.failed_one(
                "C2",
                "hw6/models/ не пуст: "
                + ", ".join(extra[:10])
                + "; обученные артефакты не сдаются — удалите их и добавьте models/* в .gitignore",
            )
    check_policy(report)
    if pristine:
        print(
            "подсказка: это стартовый репозиторий — compose.yaml и manifest.json ещё не "
            "созданы. Сначала соберите проект по README, затем повторите проверку."
        )
    return (ROOT / "compose.yaml").is_file() and (ROOT / "manifest.json").is_file()


def check_policy(report: Report) -> None:
    path = ROOT / "config" / "policy.json"
    if not path.is_file():
        return
    try:
        policy = _load_json(path)
    except (OSError, ValueError) as error:
        report.failed_one(
            "C2", "config/policy.json не читается как JSON: " + str(error)[:120]
        )
        return
    if not isinstance(policy, dict):
        report.failed_one("C2", "config/policy.json должен быть JSON-объектом")
        return
    missing = [name for name in POLICY_FIELDS if name not in policy]
    if missing:
        report.failed_one("C2", "config/policy.json без полей: " + ", ".join(missing))
    for name in POLICY_FIELDS:
        value = policy.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            report.failed_one(
                "C2",
                f"config/policy.json: {name} должен быть числом ≥ 0, получено {value!r}",
            )
    if policy.get("rollback_failures", 1) < 1 or policy.get("min_matured", 1) < 1:
        report.failed_one(
            "C2", "config/policy.json: rollback_failures и min_matured должны быть ≥ 1"
        )
    if "retrain_enabled" in policy and not isinstance(policy["retrain_enabled"], bool):
        report.failed_one(
            "C2", "config/policy.json: retrain_enabled должен быть true или false"
        )
    if not missing and all(
        not isinstance(policy.get(name), bool)
        and isinstance(policy.get(name), (int, float))
        and policy.get(name) >= 0
        for name in POLICY_FIELDS
    ):
        report.passed("C2b", "config/policy.json: четыре обязательных поля на месте")


def check_manifest(report: Report) -> dict[str, Any] | None:
    """C3: manifest.json по §1; возвращает документ или None."""
    path = ROOT / "manifest.json"
    if not path.is_file():
        return None
    try:
        manifest = _load_json(path)
    except (OSError, ValueError) as error:
        report.failed_one(
            "C3", "manifest.json не читается как JSON: " + str(error)[:120]
        )
        return None
    if not isinstance(manifest, dict):
        report.failed_one("C3", "manifest.json должен быть JSON-объектом")
        return None
    problems: list[str] = []
    transport = manifest.get("transport")
    if not isinstance(transport, dict):
        problems.append("transport должен быть объектом со счётчиками потоков (§1)")
    else:
        for name, fixed in TRANSPORT.items():
            if transport.get(name) != fixed:
                problems.append(
                    f"transport.{name}: ожидалось {fixed!r}, получено {transport.get(name)!r}"
                )
    handlers = manifest.get("handler_services")
    if (
        not isinstance(handlers, list)
        or not handlers
        or not all(isinstance(h, str) and h for h in handlers)
    ):
        problems.append(
            "handler_services: непустой список имён сервисов-обработчиков потока"
        )
    if manifest.get("ready_signal") != "consumer_group_exists":
        problems.append(
            "ready_signal: ожидалось 'consumer_group_exists', получено "
            + repr(manifest.get("ready_signal"))
        )
    for block in MANIFEST_BLOCKS:
        value = manifest.get(block)
        if (
            not isinstance(value, dict)
            or not isinstance(value.get("host"), str)
            or isinstance(value.get("port"), bool)
            or not isinstance(value.get("port"), int)
        ):
            problems.append(
                f"{block}: ожидался объект {{host: string, port: int}}, получено {value!r}"
            )
    gateway = manifest.get("gateway")
    if isinstance(gateway, dict) and (
        gateway.get("host") != "gateway" or gateway.get("port") != 8080
    ):
        problems.append("gateway: host должен быть 'gateway', port — 8080")
    addressing = manifest.get("model_addressing")
    components = manifest.get("model_components")
    if isinstance(addressing, dict):
        if not isinstance(addressing.get("host"), str) or not addressing["host"]:
            problems.append(
                "model_addressing.host: имя сервиса, на котором живут компоненты версий"
            )
    elif isinstance(components, dict) and components:
        for model, versions in components.items():
            if not isinstance(versions, dict) or not all(
                isinstance(v, str) and ":" in v for v in versions.values()
            ):
                problems.append(f"model_components.{model}: версии → 'host:port'")
    else:
        problems.append(
            "нужна model_addressing (host, base_port) или model_components (§1, §2.6)"
        )
    entry = manifest.get("train_entrypoint")
    if not isinstance(entry, str) or not entry.strip():
        problems.append("train_entrypoint: непустая команда конвейера обучения (§2.9)")
    if problems:
        report.failed_one("C3", "manifest.json: " + "; ".join(problems))
        return None
    report.passed(
        "C3",
        "manifest.json: транспорт, обработчики, блоки, адресация и train_entrypoint в порядке",
    )
    return manifest


def _volumes(service: dict[str, Any]) -> list[dict[str, Any]]:
    result = []
    for item in service.get("volumes") or []:
        if isinstance(item, dict):
            result.append(item)
    return result


def check_compose(report: Report, manifest: dict[str, Any] | None) -> None:
    """C4: docker compose config (только когда Docker доступен)."""
    if not shutil.which("docker"):
        report.skip(
            "C4",
            "docker не установлен: compose не проверен (проверьте границы §1 сами)",
        )
        return
    compose = ROOT / "compose.yaml"
    with tempfile.TemporaryDirectory(prefix="hw6-check-") as tmp:
        env = {
            k: os.environ.get(k, "")
            for k in (
                "HOME",
                "LANG",
                "PATH",
                "DOCKER_HOST",
                "DOCKER_CONTEXT",
                "XDG_RUNTIME_DIR",
            )
            if os.environ.get(k)
        }
        env["HW6_INPUT_DIR"] = str(Path(tmp) / "input")
        env["HW6_VALIDATION_DIR"] = str(Path(tmp) / "validation")
        command = [
            "docker",
            "compose",
            "--project-directory",
            str(ROOT),
            "-f",
            str(compose),
            "config",
            "--format",
            "json",
        ]
        try:
            result = subprocess.run(
                command,
                cwd=ROOT,
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=120,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            report.skip(
                "C4", "docker compose config не выполнился: " + type(error).__name__
            )
            return
        if result.returncode:
            report.failed_one(
                "C4",
                "docker compose config вернул ошибку: "
                + (result.stderr.strip()[:400] or "без вывода"),
            )
            return
        try:
            config = json.loads(result.stdout)
        except ValueError:
            report.failed_one("C4", "docker compose config вернул не JSON")
            return
        try:
            services = config["services"]
        except (KeyError, TypeError):
            report.failed_one("C4", "в compose нет секции services")
            return
        problems: list[str] = []
        for name, raw in services.items():
            if not isinstance(raw, dict):
                problems.append(f"{name}: неверное определение сервиса")
                continue
            ports = raw.get("ports") or []
            if ports and name != "gateway":
                problems.append(
                    f"{name}: публикует порт {ports}; наружу — только gateway:8080"
                )
            if name == "gateway":
                published = {
                    str(p.get("published")) for p in ports if isinstance(p, dict)
                }
                targets = {str(p.get("target")) for p in ports if isinstance(p, dict)}
                if published != {"8080"} or targets != {"8080"}:
                    problems.append(
                        f"gateway: ожидалась публикация 8080:8080, получено {ports}"
                    )
            if "build" not in raw and not isinstance(raw.get("image"), str):
                problems.append(f"{name}: нужен image или build")
            image = raw.get("image")
            if "build" not in raw and isinstance(image, str) and not _DIGEST_PIN.search(image):
                problems.append(
                    f"{name}: image должен быть закреплён digest'ом (@sha256:…): {image}"
                )
            for option in FORBIDDEN_SERVICE_OPTIONS:
                if raw.get(option):
                    problems.append(f"{name}: запрещённая опция {option}")
            if raw.get("profiles"):
                problems.append(f"{name}: profiles запрещены")
            if raw.get("privileged") is True:
                problems.append(f"{name}: privileged запрещён")
        if "gateway" not in services:
            problems.append("нет сервиса gateway")
        redis = "redis"
        if isinstance(manifest, dict):
            redis = str(
                (manifest.get("transport") or {}).get("redis_service") or "redis"
            )
            handlers = manifest.get("handler_services") or []
        else:
            handlers = []
        for name in ("gateway", redis, *handlers):
            service = services.get(name)
            if service is None:
                if name in handlers and name not in ("gateway", redis):
                    problems.append(
                        f"manifest.json: handler_services называет {name}, а такого сервиса нет в compose"
                    )
                else:
                    problems.append(f"нет сервиса {name}")
                continue
            if not isinstance(service.get("healthcheck"), dict):
                problems.append(f"{name}: нужен healthcheck")
        input_dir = env["HW6_INPUT_DIR"]
        validation_dir = env["HW6_VALIDATION_DIR"]
        input_seen = validation_seen = False
        for name, raw in services.items():
            if not isinstance(raw, dict):
                continue
            for mount in _volumes(raw):
                if mount.get("type") != "bind":
                    continue
                source = str(mount.get("source", ""))
                target = str(mount.get("target", ""))
                read_only = mount.get("read_only") is True
                if source in (input_dir, validation_dir):
                    if not read_only:
                        problems.append(
                            f"{name}: доверенный каталог {target} должен быть смонтирован read-only"
                        )
                    if source == input_dir:
                        input_seen = True
                    else:
                        validation_seen = True
                    continue
                if source.startswith(tmp):
                    continue
                if not read_only and not (
                    target.rstrip("/").endswith("/models")
                    or target == "/models"
                    or "/models/" in target
                ):
                    problems.append(
                        f"{name}: bind {target} должен быть read-only (писать можно только в models/)"
                    )
        if not input_seen:
            problems.append(
                "нет read-only монтирования ${HW6_INPUT_DIR} (обучающий вход курса, §2)"
            )
        if not validation_seen:
            problems.append(
                "нет read-only монтирования ${HW6_VALIDATION_DIR} (validation.json для evaluate, §2)"
            )
        if problems:
            report.failed_one("C4", "; ".join(problems))
        else:
            report.passed(
                "C4",
                "docker compose config: только gateway:8080 наружу, healthcheck у входа, Redis "
                "и обработчиков, доверенные каталоги read-only, записи только в models/",
            )


def check_dashboard(report: Report) -> None:
    """C5: минимальный Grafana dashboard по пяти семействам метрик (§12)."""
    path = ROOT / "grafana" / "dashboard.json"
    if not path.is_file():
        return
    try:
        dashboard = _load_json(path)
    except (OSError, ValueError) as error:
        report.failed_one(
            "C5", "grafana/dashboard.json не читается как JSON: " + str(error)[:120]
        )
        return
    expressions = [
        str(target.get("expr", ""))
        for panel in (dashboard.get("panels") or [])
        if isinstance(panel, dict)
        for target in (panel.get("targets") or [])
        if isinstance(target, dict)
    ]
    missing = [
        name
        for name, tokens in PANEL_FAMILIES.items()
        if not any(token in expr for token in tokens for expr in expressions)
    ]
    if not expressions:
        report.failed_one("C5", "grafana/dashboard.json без панелей с запросами")
    elif missing:
        report.failed_one(
            "C5",
            "grafana/dashboard.json без панелей: "
            + ", ".join(missing)
            + " (минимальный dashboard, §12)",
        )
    else:
        report.passed("C5", "grafana/dashboard.json: панели по пяти семействам метрик")


def main() -> int:
    parser = argparse.ArgumentParser(description="Локальная проверка HW6")
    parser.add_argument(
        "--skip-compose", action="store_true", help="не рендерить docker compose config"
    )
    args = parser.parse_args()
    report = Report()
    check_course_data(report)
    both = check_tree(report)
    manifest = check_manifest(report)
    if args.skip_compose:
        report.skip("C4", "пропущено (--skip-compose)")
    elif both:
        check_compose(report, manifest)
    else:
        report.skip(
            "C4", "compose.yaml и/или manifest.json отсутствуют: compose не проверен"
        )
    check_dashboard(report)
    if report.failed:
        print(
            "FAIL: локальная проверка HW6 не пройдена; смотрите сообщения выше",
            file=sys.stderr,
        )
        return 1
    print("PASS: статическая проверка HW6 пройдена по всем пунктам")
    print(
        "Это проверка структуры, а не поведения: сценарии data/scenarios/, порог скора и runbook проверяет сервер."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
