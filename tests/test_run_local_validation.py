"""Guard and adapter tests for the local mechanism-validation driver.

Strategy-agnostic: fake bars only, no core-repo imports, no strategy values.
"""
import importlib.util
import sys
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

_SPEC = importlib.util.spec_from_file_location(
    "run_local_validation",
    Path(__file__).resolve().parents[1] / "scripts" / "run_local_validation.py")
drv = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = drv
_SPEC.loader.exec_module(drv)


class _Wall:
    def __init__(self, value):
        self.value = value

    def iso(self):
        return self.value.isoformat()


def _bar(ts, spread):
    return SimpleNamespace(
        key=SimpleNamespace(open_wall=_Wall(ts)),
        open=1.0, high=1.1, low=0.9, close=1.05, tickvol=7,
        spread_points_min=spread)


def _series(bars):
    prov = SimpleNamespace(
        timeframe="M15", file="fake.parquet", sha256="0" * 64, rows=len(bars),
        bytes=1, first_wall=bars[0].key.open_wall, last_wall=bars[-1].key.open_wall,
        missing_spread=sum(b.spread_points_min is None for b in bars))
    return SimpleNamespace(symbol="FAKE", provenance=prov,
                           bars=lambda: tuple(bars), gaps=lambda: ())


class GuardTests(unittest.TestCase):
    def test_forbidden_env_by_name_only(self):
        env = {"PATH": "x", "MARKET_TS_OFFSET_HOURS": "secret-ish",
               "BT_ANYTHING": "1", "ZONE_TP_X": "1", "TIMESCALE_DSN": "hidden"}
        self.assertEqual(drv.forbidden_env_present(env),
                         ["BT_ANYTHING", "MARKET_TS_OFFSET_HOURS",
                          "TIMESCALE_DSN", "ZONE_TP_X"])

    def test_guard_rejects_forbidden_env_before_any_fallback(self):
        with self.assertRaises(drv.GuardError):
            drv.check_guards(Path("/nonexistent"), "abc", {"MARKET_DATA_DIR": "/tmp"})

    def test_guard_rejects_pythonpath(self):
        with self.assertRaises(drv.GuardError):
            drv.check_guards(Path("/nonexistent"), "abc", {"PYTHONPATH": "/tmp"})

    def test_guard_rejects_missing_core_root(self):
        with self.assertRaises(drv.GuardError):
            drv.check_guards(Path("/nonexistent"), "abc", {})

    def test_canonical_hash_is_key_order_independent(self):
        self.assertEqual(drv.canonical_sha256({"a": 1, "b": [2]}),
                         drv.canonical_sha256({"b": [2], "a": 1}))


class AdapterTests(unittest.TestCase):
    def test_half_open_unshifted_wall_and_null_spread_kept(self):
        try:
            import pandas  # noqa: F401
        except ImportError:
            self.skipTest("pandas not installed")
        bars = [_bar(datetime(2026, 1, 1, 0, 0), 11),
                _bar(datetime(2026, 1, 1, 0, 15), None),
                _bar(datetime(2026, 1, 1, 0, 30), 12)]
        df, info = drv.adapt(_series(bars), datetime(2026, 1, 1),
                             datetime(2026, 1, 1, 0, 30))
        self.assertEqual(info["rows_in_window"], 2)          # end exclusive
        self.assertEqual([t.strftime("%H:%M") for t in df["time"]],
                         ["00:00", "00:15"])                  # labels unshifted
        self.assertEqual(list(df["volume"]), [7, 7])         # tickvol, declared
        self.assertTrue(df["spread_points_min"].isna().iloc[1])  # NULL kept
        self.assertNotIn("spread", df.columns)                # never execution spread
        self.assertEqual(info["null_spread_in_window"], 1)

    def test_empty_window_fails_closed(self):
        try:
            import pandas  # noqa: F401
        except ImportError:
            self.skipTest("pandas not installed")
        with self.assertRaises(drv.GuardError):
            drv.adapt(_series([_bar(datetime(2026, 1, 1), 1)]),
                      datetime(2026, 2, 1), datetime(2026, 2, 2))


if __name__ == "__main__":
    unittest.main()
