"""Guard and adapter tests for the local mechanism-validation driver.

Strategy-agnostic: fake bars only, no core-repo imports, no strategy values.
"""
import importlib.util
import json
import sqlite3
import sys
import tempfile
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
            drv.check_guards(Path("/nonexistent"), "a" * 40, {})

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


class JsonSourceTests(unittest.TestCase):
    BASE = ["--core-root", "/c", "--expect-core-sha", "x", "--data-root", "/d",
            "--batch-id", "b", "--json-manifest", "/d/m.json",
            "--json-manifest-sha256", "0" * 64, "--symbol", "FAKE",
            "--start-wall", "2026-01-01T00:00:00",
            "--end-wall", "2026-01-02T00:00:00", "--out-dir", "/o",
            "--mode", "probe", "--label", "t"]

    def test_source_json_is_the_only_legal_value(self):
        args = drv.build_parser().parse_args(["--source", "json"] + self.BASE)
        self.assertEqual(args.source, "json")
        for bad in (["--source", "parquet"], ["--source", "auto"],
                    ["--source", "timescale"], []):  # missing is also red
            with self.assertRaises(SystemExit) as cm:
                drv.build_parser().parse_args(bad + self.BASE)
            self.assertNotEqual(cm.exception.code, 0)

    def test_no_fallback_or_bar_parsing_in_this_repo_driver(self):
        src = (Path(__file__).resolve().parents[1]
               / "scripts" / "run_local_validation.py").read_text()
        for banned in ("read_parquet", "pyarrow", "market_store", "gzip",
                       "load_batch(", "--allow-fallback", "TIMESCALE_DSN="):
            self.assertNotIn(banned, src, banned)
        self.assertIn("load_json_batch", src)

    def test_old_stack_freeze_note_present(self):
        readme = (Path(__file__).resolve().parents[1] / "README.md").read_text()
        self.assertIn("冻结", readme)
        self.assertIn("--source json", readme)


class EnvAllowlistTests(unittest.TestCase):
    """Unknown keys are refused by rule, not by remembering their names.

    Key names here are invented on purpose: this repo names no core switch.
    """

    def test_any_unlisted_key_is_refused_even_empty(self):
        for key in ("UNLISTED_SWITCH", "SOME_CLOCK_OFFSET_HOURS",
                    "EXAMPLE_ROUTE_MODE", "EXAMPLE_GATE_ENFORCE",
                    "EXAMPLE_REQUIRE_X_FAKE",  # runtime-built suffix shape
                    "TZ", "PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP",
                    "PYTHONHASHSEED", "BATCH_ID", "CORE_SHA", "HTTP_PROXY",
                    "OMP_NUM_THREADS"):
            self.assertEqual(drv.forbidden_env_present({"PATH": "x", key: ""}),
                             [key], key)
            self.assertEqual(drv.forbidden_env_present({"PATH": "x", key: "1"}),
                             [key], key)

    def test_clean_local_and_common_runner_env_pass(self):
        env = {k: "x" for k in (
            "PATH", "HOME", "USER", "LOGNAME", "SHELL", "PWD", "SHLVL", "_",
            "TERM", "LANG", "LC_ALL", "HOSTNAME", "TMPDIR", "VIRTUAL_ENV",
            "CI", "GITHUB_ACTIONS", "GITHUB_SHA", "GITHUB_WORKSPACE",
            "GITHUB_RUN_ID", "GITHUB_REF", "GITHUB_REPOSITORY",
            "GITHUB_EVENT_NAME", "GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_PATH",
            "RUNNER_OS", "RUNNER_ARCH", "RUNNER_TEMP", "RUNNER_TOOL_CACHE",
            "RUNNER_NAME", "RUNNER_ENVIRONMENT", "ACTIONS_RUNTIME_URL",
            "ACTIONS_CACHE_URL", "ImageOS", "ImageVersion",
            "AGENT_TOOLSDIRECTORY", "ANDROID_HOME", "JAVA_HOME",
            "JAVA_HOME_17_X64", "GOROOT_1_22_X64", "DOTNET_ROOT", "NVM_DIR",
            "CONDA", "PIPX_HOME", "XDG_CONFIG_HOME", "DEBIAN_FRONTEND",
            "pythonLocation", "Python_ROOT_DIR", "LD_LIBRARY_PATH",
            "PKG_CONFIG_PATH", "SSL_CERT_FILE")}
        self.assertEqual(drv.forbidden_env_present(env), [])

    def test_snapshot_records_names_only_and_counts_credential_like(self):
        snap = drv.env_snapshot({"PATH": "/secret/place", "HOME": "/h",
                                 "ACTIONS_RUNTIME_TOKEN": "hidden-value"})
        self.assertEqual(snap["allowlisted_keys_present"], ["HOME", "PATH"])
        self.assertEqual(
            snap["credential_like_allowlisted_keys_present_count"], 1)
        self.assertNotIn("hidden-value", json.dumps(snap))
        self.assertNotIn("TOKEN", json.dumps(snap))
        self.assertNotIn("/secret/place", json.dumps(snap))

    def test_guard_refuses_unlisted_env_before_looking_at_the_tree(self):
        with self.assertRaises(drv.GuardError):
            drv.check_guards(Path("/nonexistent"), "a" * 40,
                             {"UNLISTED_SWITCH": "off"})


class CoreShaPinTests(unittest.TestCase):
    HEAD = "0123456789abcdef0123456789abcdef01234567"

    def _core(self, tmp):
        core = Path(tmp)
        (core / "sd_trading_system").mkdir()
        (core / "sd_trading_system" / "__init__.py").write_text("")
        (core / "research" / "clean_model").mkdir(parents=True)
        (core / "config.yaml").write_text("")
        (core / ".git").mkdir()
        return core

    def _patched(self, fn):
        orig = drv.repo_state
        drv.repo_state = lambda repo: {"path": str(repo), "head": self.HEAD,
                                       "branch": "b", "porcelain": ""}
        try:
            return fn()
        finally:
            drv.repo_state = orig

    def test_only_the_full_lowercase_sha_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            core = self._core(tmp)
            bad = ("", "0", self.HEAD[:39], self.HEAD + "0",
                   self.HEAD.upper(), "g" * 40, " " + self.HEAD,
                   self.HEAD + "\n", "f" * 40)  # last: well-formed, wrong
            for sha in bad:
                with self.assertRaises(drv.GuardError, msg=repr(sha)):
                    self._patched(lambda s=sha: drv.check_guards(core, s, {}))
            state = self._patched(lambda: drv.check_guards(core, self.HEAD, {}))
            self.assertEqual(state["core"]["head"], self.HEAD)


class ShadowGateTests(unittest.TestCase):
    def test_shadow_failure_writes_no_success_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            for counts in ({"shadow_path_ok": False}, {}, None):
                out = Path(tmp) / "run"
                with self.assertRaises(drv.GuardError):
                    drv.write_result(out, {"mode": "run", "counts": counts})
                self.assertFalse((out / "result.json").exists())
                self.assertFalse(out.exists())

    def test_shadow_ok_and_probe_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = drv.write_result(Path(tmp) / "r",
                                 {"mode": "run",
                                  "counts": {"shadow_path_ok": True}})
            self.assertTrue(f.is_file())
            f = drv.write_result(Path(tmp) / "p", {"mode": "probe"})
            self.assertTrue(f.is_file())


class ArtifactShapeTests(unittest.TestCase):
    def test_argv_and_repo_state_carry_no_absolute_paths(self):
        argv = drv.artifact_argv([
            "/somewhere/scripts/run_local_validation.py", "--source", "json",
            "--core-root", "/private/core", "--data-root=/private/data",
            "--json-manifest", "/private/m.json", "--out-dir", "/private/out",
            "--symbol", "FAKE", "--expect-core-sha", "a" * 40,
            "--label", "/private/label"])
        self.assertNotIn("/private", json.dumps(argv))
        self.assertNotIn("/somewhere", json.dumps(argv))
        self.assertEqual(argv[0], "run_local_validation.py")
        self.assertIn("FAKE", argv)
        self.assertIn("a" * 40, argv)
        state = drv.artifact_repo_state(
            {"path": "/private/core", "head": "a" * 40, "branch": "b",
             "porcelain": " M secret_name.py"})
        self.assertEqual(state, {"head": "a" * 40, "branch": "b",
                                 "clean": False})

    def test_ledger_schema_is_hashed_not_named(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "ledger.db"
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE t (alpha_col TEXT, beta_col TEXT, "
                        "status TEXT)")
            con.execute("INSERT INTO t VALUES ('1', '2', 'OPEN')")
            con.commit()
            con.close()
            counts = drv.shadow_ledger_counts(
                SimpleNamespace(_shadow_db=str(db)))
            blob = json.dumps(counts)
            self.assertNotIn("alpha_col", blob)
            self.assertNotIn("beta_col", blob)
            entry = counts["tables"]["t"]
            self.assertEqual(entry["column_count"], 3)
            self.assertEqual(len(entry["columns_sha256"]), 64)
            self.assertEqual(entry["rows"], 1)
            self.assertEqual(entry["by_status"], {"OPEN": 1})
