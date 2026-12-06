#!/usr/bin/env python3
"""Записи ``hgb`` для полосы опорных моделей прокси (``tools/hgb_band.json``).

Только этот шаг генератора нуждается в scikit-learn; всё остальное считает
``build_data.py`` на stdlib. Скрипт берёт из ``build_data`` те же окна, те же
признаки и те же обучающие недели, учит
``HistGradientBoostingRegressor(max_iter=200, learning_rate=0.05, max_depth=4,
random_state=0)`` (параметры аудита) и пишет MAE двух моделей — ``hgb`` (строки
с полным лагом 52) и ``hgb_lag52_zero`` (97 недель, лаг 52 = 0 у ранних) — на
каждом из трёх окон:

    <python со scikit-learn> hw6/data/tools/band_hgb.py \
        --weekly-slices <путь>/weekly_slices.csv

``build_data.py`` включает файл в ``proxy/band.json`` (``--hgb-band``).
Числа зависят от версии scikit-learn (и libm); версия и параметры записаны
в ``source``.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import build_data as bd  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="hgb-записи полосы прокси")
    parser.add_argument("--weekly-slices", type=Path, required=True)
    parser.add_argument("--slices", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=bd.TOOLS / "hgb_band.json")
    args = parser.parse_args(argv)
    try:
        import sklearn
        from sklearn.ensemble import HistGradientBoostingRegressor
    except ImportError:
        print(
            "нужен scikit-learn: uv venv && uv pip install scikit-learn",
            file=sys.stderr,
        )
        return 2

    names, _weeks, table = bd.load_weekly_table(args.weekly_slices)
    bd.load_course_slices(args.slices)
    proxy = bd.proxy_facts(names, table)
    params = {"max_iter": 200, "learning_rate": 0.05, "max_depth": 4, "random_state": 0}
    result: dict[str, dict[str, float]] = {}
    for label, spec in bd.band_windows(names, table, proxy).items():
        H = spec["history"]
        entry: dict[str, float] = {}
        for name, fit_weeks in (
            ("hgb", spec["fit_full"]),
            ("hgb_lag52_zero", spec["fit_lag"]),
        ):
            X = [row for week in fit_weeks for row in bd.band_features(H, week)]
            y = [H.d(n, week) for week in fit_weeks for n in H.names]
            model = HistGradientBoostingRegressor(**params).fit(X, y)
            predictions = [
                [max(0.0, value) for value in model.predict(bd.band_features(H, week))]
                for week in spec["eval"]
            ]
            entry[name] = bd.band_mae({name: predictions}, spec["facts"])[name]
        result[label] = entry
    document = {
        "source": {
            "tool": "band_hgb.py",
            "library": "scikit-learn",
            "scikit-learn": sklearn.__version__,
            "python": platform.python_version(),
            "params": params,
        },
        "mae": result,
    }
    args.out.write_bytes(bd._json(document))
    print(json.dumps(document, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
