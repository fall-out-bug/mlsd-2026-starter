"""Regression tests for the public HW5 launcher, without Docker."""

import importlib.util
import io
import subprocess
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, call, patch

SPEC = importlib.util.spec_from_file_location(
    "hw5_check", Path(__file__).resolve().parents[1] / "check.py"
)
assert SPEC is not None and SPEC.loader is not None
check = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check
SPEC.loader.exec_module(check)


class CheckTest(unittest.TestCase):
    def test_pause_polling_contract_and_resume(self):
        record_id = "1770000000000-0"
        for kind in ("event", "request"):
            field = f"{kind}_id"
            for detail, expected_failure in (
                ({"id": record_id, field: "probe"}, None),
                ({"redis_record": record_id, field: "probe"}, None),
                ({"entry_id": record_id, "id": "probe"}, None),
                (f"{record_id}:probe", "detail должен быть JSON-объектом; получен str"),
                (
                    [record_id, "probe"],
                    "detail должен быть JSON-объектом; получен list",
                ),
                (None, "detail должен быть JSON-объектом; получен NoneType"),
                ({"id": "other", field: "probe"}, "нет строкового ID записи"),
                ({"id": record_id, field: 42}, f"не содержит строковый {field}"),
                ({"id": record_id}, f"не содержит строковый {field}"),
            ):
                with self.subTest(kind=kind, detail=detail):
                    environment = {}
                    payload = {field: "probe"}
                    transport = Mock()
                    transport.worker_http.side_effect = [
                        (200, {"armed": "after_receive"}),
                        (200, {"paused_at": None, "detail": None}),
                        (200, {"paused_at": "2026-11-29T01:30:00Z", "detail": detail}),
                        (200, None),
                    ]
                    transport.xadd.return_value = record_id

                    report = check.Report()
                    with (
                        patch.object(check, "_worker_http", transport.worker_http),
                        patch.object(check, "_xadd", transport.xadd),
                        patch.object(check.time, "sleep"),
                        patch.object(
                            check, "_wait_boundary", return_value=(True, "")
                        ) as wait,
                        redirect_stdout(io.StringIO()),
                        redirect_stderr(io.StringIO()),
                    ):
                        check._check_pause(report, environment, kind, payload)

                    self.assertEqual(
                        transport.mock_calls,
                        [
                            call.worker_http(
                                environment,
                                "POST",
                                "/admin/pause",
                                {"point": "after_receive", "kind": kind},
                            ),
                            call.xadd(environment, f"hw5:{kind}s", payload),
                            call.worker_http(environment, "GET", "/admin/pause"),
                            call.worker_http(environment, "GET", "/admin/pause"),
                            call.worker_http(environment, "POST", "/admin/resume", {}),
                        ],
                    )
                    self.assertEqual(len(report.items), 1)
                    self.assertEqual(report.items[0].code, f"T6-{kind}")
                    if expected_failure:
                        self.assertTrue(report.failed)
                        self.assertIn(expected_failure, report.items[0].message)
                        wait.assert_not_called()
                    else:
                        self.assertFalse(report.failed)
                        target = (1770000000000, 0)
                        events, requests = (
                            (target, (0, 0)) if kind == "event" else ((0, 0), target)
                        )
                        wait.assert_called_once_with(
                            environment, events, requests, check.PAUSE_TIMEOUT
                        )

    def test_pause_timeout_is_distinct_from_invalid_detail(self):
        with (
            patch.object(
                check.time, "monotonic", side_effect=[0, 0, check.PAUSE_TIMEOUT]
            ),
            patch.object(check.time, "sleep"),
            patch.object(
                check, "_worker_http", return_value=(200, {"paused_at": None})
            ),
        ):
            error = check._wait_pause({}, "1770000000000-0", "event_id", "probe")

        self.assertIn("paused_at остался null", error)

    def test_smoke_removes_volumes_after_failed_startup(self):
        with (
            patch.object(
                check, "_run", return_value=subprocess.CompletedProcess([], 0)
            ) as run,
            patch.object(
                check, "_up", side_effect=check.InvalidProject("compose_up_failed")
            ),
            redirect_stdout(io.StringIO()),
            self.assertRaises(check.InvalidProject),
        ):
            check.smoke(check.Report(), {"check_toy": {}}, 60)

        self.assertEqual(run.call_count, 2)
        for invocation in run.call_args_list:
            self.assertEqual(
                invocation.args[0][-3:], ["down", "-v", "--remove-orphans"]
            )

    def test_main_prints_assessed_and_unassessed_coverage(self):
        def preflight(report):
            report.passed_one("C1", "Compose")

        def smoke(report, _fixture, _timeout):
            for code in (
                "RUN",
                "T0",
                "T1",
                "T2",
                "T3",
                "T4",
                "T5",
                "T6-event",
                "T6-request",
            ):
                report.passed_one(code, "проверка")

        for args in ([], ["--preflight-only"]):
            with (
                self.subTest(args=args),
                patch.object(sys, "argv", ["check.py", *args]),
                patch.object(check, "preflight", side_effect=preflight),
                patch.object(check, "check_tree"),
                patch.object(check, "check_input"),
                patch.object(check, "smoke", side_effect=smoke),
                redirect_stdout(io.StringIO()) as stdout,
            ):
                self.assertEqual(check.main(), 0)
            output = stdout.getvalue()
            self.assertIn("PASS C1", output)
            self.assertIn(
                "NOT_ASSESSED: остальные точки паузы и восстановление", output
            )
            self.assertNotIn("по всем пунктам", output)
            if args:
                self.assertNotIn("PASS T6", output)
                self.assertIn("NOT_ASSESSED: не выполнены RUN", output)
            else:
                self.assertIn("PASS T6-event", output)
                self.assertIn("PASS T6-request", output)
                self.assertIn(
                    "PASS: проверенные локальные сценарии HW5 пройдены", output
                )
