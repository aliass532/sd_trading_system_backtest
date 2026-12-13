"""SG-03/SG-09/SG-10 guards for the backtest new chain."""
import hashlib
import importlib.util
import json
import shutil
from copy import deepcopy
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


gate = _load("clean_chain_gate")
driver = _load("clean_chain_driver")
REGISTRY = json.loads((ROOT / "scripts/clean_chain_registry.json").read_text())
DRIVER = "scripts/clean_chain_driver.py"


def test_sg03_current_tree_green():
    assert gate.check_tree(ROOT) == []
    assert REGISTRY["files"]["scripts/batch0_clean_chain.py"]["profile"] \
        == "legacy-advisory"
    assert REGISTRY["files"]["scripts/run_local_validation.py"]["profile"] == "probe"


@pytest.mark.parametrize("bad", [
    "import run_backtest\n", "import run_local_validation\n",
    "import statistics\n", "import scipy\n", "import subprocess\n",
    "import os\n", "from sd_trading_system.testing import dual_track_backtester\n",
    "x = eval('1')\n", "x = json\n", "json = 1\n", "x = json.dumps\n",
    "import importlib\n", "from pathlib import *\n",
])
def test_sg03_driver_capability_red(bad):
    source = (ROOT / DRIVER).read_text() + bad
    assert gate.check_source(source, path=DRIVER, entry=REGISTRY["files"][DRIVER])


def test_sg03_unclassified_missing_unmarked_red(tmp_path):
    shutil.copytree(ROOT / "scripts", tmp_path / "scripts",
                    ignore=shutil.ignore_patterns("__pycache__"))
    (tmp_path / "scripts/surprise.bash").write_text("echo\n")
    assert gate.check_tree(tmp_path)
    (tmp_path / "scripts/surprise.bash").unlink()
    (tmp_path / "scripts/run_backtest.py").unlink()
    assert any("frozen is not deleted" in p for p in gate.check_tree(tmp_path))
    shutil.copy(ROOT / "scripts/run_backtest.py", tmp_path / "scripts/")
    probe = tmp_path / "scripts/run_local_validation.py"
    probe.write_text(probe.read_text().replace(
        "mechanism_only_local_validation", "gone"))
    assert any("isolation marker" in p for p in gate.check_tree(tmp_path))


def test_sg03_driver_pinned_bytes_only(tmp_path):
    artifact = tmp_path / "artifact.json"
    artifact.write_text(json.dumps({"core": "validated"}))
    pin = hashlib.sha256(artifact.read_bytes()).hexdigest()
    assert driver.artifact_ref(artifact, pin)["artifact_sha256"] == pin
    out = tmp_path / "out"
    driver.land_artifact(artifact, out, pin)
    assert (out / "artifact.json").read_bytes() == artifact.read_bytes()
    with pytest.raises(driver.DriverError):
        driver.artifact_ref(artifact, "b" * 64)
    with pytest.raises(TypeError):
        driver.land_artifact(artifact, out, pin, value=1.5)


def test_sg09_ci_same_entry_no_dispatch():
    text = (ROOT / ".github/workflows/clean-chain-gate.yml").read_text()
    assert "python -I scripts/clean_chain_gate.py --check ." in text
    assert "workflow_dispatch" not in text and "|| true" not in text
    assert "run_backtest" not in text and "json-validation" in text


def test_sg10_legacy_retained():
    assert (ROOT / "scripts/batch0_clean_chain.py").is_file()
    assert "advisory" in (ROOT / "scripts/legacy_migration.md").read_text()


@pytest.mark.parametrize("bad", [
    "\njson.loads = lambda s: {}\n",
    "\ndel json.loads\n",
    "\ndef _p(module):\n    module.loads = lambda s: {}\n",
    "\nx = __loader__\n",
    "\nx = __spec__\n",
    "\ndef _p(d):\n    return d.now()\n",
])
def test_sg_r2_driver_capability_surface_red(bad):
    source = (ROOT / DRIVER).read_text() + bad
    assert gate.check_source(source, path=DRIVER,
                             entry=REGISTRY["files"][DRIVER]), bad


@pytest.mark.parametrize("bad", [
    "\ndef _p(self):\n    self.read_bytes = lambda *a, **k: b'x'\n_p(Path)\n",
    "\ndef _r(self):\n    del self.read_bytes\n_r(Path)\n",
    "\nclass _L:\n    def m(self, o):\n        self = o\n"
    "        self.read_bytes = lambda *a, **k: b'x'\n",
    "\nclass _L:\n    @staticmethod\n    def m(self):\n"
    "        self.read_bytes = 1\n",
    "\nclass _L:\n    def read_bytes(self):\n        self.name = 1\n"
    "_L.read_bytes(Path)\n",                # unbound off the class
])
def test_sg_r3_self_name_is_not_an_instance(bad):
    source = (ROOT / DRIVER).read_text() + bad
    assert gate.check_source(source, path=DRIVER,
                             entry=REGISTRY["files"][DRIVER]), bad


def test_sg_r3_real_instance_mutation_stays_green():
    source = (ROOT / DRIVER).read_text() + (
        "\nclass _L:\n    def m(self, v):\n        self.name = v\n")
    assert gate.check_source(source, path=DRIVER,
                             entry=REGISTRY["files"][DRIVER]) == []


@pytest.mark.parametrize("bad", [
    # the R3 holes, verbatim shapes
    "\nclass _L:\n    def mkdir(self):\n        self.read_bytes = 1\n"
    "class _M(_L):\n    pass\n_M.mkdir(Path)\n",
    "\nclass _L:\n    def mkdir(self):\n        self.read_bytes = 1\n"
    "class _M(_L):\n    pass\nclass _N(_M):\n    pass\n_N.mkdir(Path)\n",
    "\ndef property(f):\n    return f\nclass _L:\n    @property\n"
    "    def mkdir(self):\n        self.read_bytes = 1\n_L.mkdir(Path)\n",
    "\nproperty = lambda f: f\nclass _L:\n    @property\n"
    "    def mkdir(self):\n        self.read_bytes = 1\n_L.mkdir(Path)\n",
    "\nclass _L:\n    property = lambda f: f\n    @property\n"
    "    def mkdir(self):\n        self.read_bytes = 1\n",
])
def test_sg_r4_inherited_and_shadowed_decorator_red(bad):
    assert gate.check_source((ROOT / DRIVER).read_text() + bad, path=DRIVER,
                             entry=REGISTRY["files"][DRIVER]), bad


def test_sg_r4_legitimate_inheritance_stays_green():
    for good in (
            "\nclass _L:\n    def mkdir(self):\n        self.name = 1\n"
            "class _M(_L):\n    pass\n_M().mkdir()\n",
            "\nclass _L:\n    @property\n    def mkdir(self):\n"
            "        self.name = 1\n        return 1\n"):
        assert gate.check_source((ROOT / DRIVER).read_text() + good,
                                 path=DRIVER,
                                 entry=REGISTRY["files"][DRIVER]) == [], good


# SG-R5: user ruling A -- class access default-deny, no MRO model

_BMUT = "self.read_bytes = lambda *a, **k: b'x'"
_BL = f"\nclass _L:\n    def mkdir(self):\n        {_BMUT}\n"


@pytest.mark.parametrize("bad", [
    "\nclass _A:\n    @property\n    def mkdir(self):\n        return 1\n"
    "class _B(_A):\n    pass\nclass _C(_A):\n    def mkdir(self):\n"
    f"        {_BMUT}\nclass _D(_B, _C):\n    pass\n_D.mkdir(Path)\n",
    f"\nclass _A:\n    def mkdir(self):\n        {_BMUT}\n"
    "class _B(_A):\n    @property\n    def mkdir(self):\n        return 1\n"
    "class _C(_A):\n    pass\nclass _D(_C, _B):\n    pass\nx = _D.mkdir\n",
    _BL + "class _M(_L):\n    mkdir: int\n_M.mkdir(Path)\n",
    _BL + "class _M(_L):\n    mkdir = 1\n    del mkdir\n_M.mkdir(Path)\n",
    _BL + "class _M(_L):\n    if False:\n        mkdir = 1\n_M.mkdir(Path)\n",
    "\nclass _X:\n    global property\n    property = lambda f: f\n"
    f"class _L:\n    @property\n    def mkdir(self):\n        {_BMUT}\n",
    _BL + "def _g():\n    class _L:\n        mkdir = 1\n    return _L\n"
          "_L.mkdir(Path)\n",
    "\nclass _L:\n    @classmethod\n    def mkdir(cls):\n        return 1\n"
    "x = _L.mkdir()\n",
    "\nclass _L:\n    mkdir = 1\nx = _L.mkdir\n",
])
def test_sg_r5_class_access_default_deny_red(bad):
    assert gate.check_source((ROOT / DRIVER).read_text() + bad, path=DRIVER,
                             entry=REGISTRY["files"][DRIVER]), bad


def test_sg_r5_exact_registration_and_instances_stay_green():
    entry = deepcopy(REGISTRY["files"][DRIVER])
    entry["class_accesses"] = [
        {"shape": "_L.mkdir", "reason": "synthetic exact place",
         "scope": "_g", "count": 1}]
    source = (ROOT / DRIVER).read_text() + (
        "\nclass _L:\n    @classmethod\n    def mkdir(cls):\n"
        "        return 1\ndef _g():\n    return _L.mkdir()\n")
    assert gate.check_source(source, path=DRIVER, entry=entry) == []
    assert gate.check_source(source + "\ndef _h():\n    return _L.mkdir()\n",
                             path=DRIVER, entry=entry)
    entry["class_accesses"] = [
        {"shape": "_L.*", "reason": "x", "scope": "_g", "count": 1}]
    assert gate.check_source((ROOT / DRIVER).read_text(), path=DRIVER,
                             entry=entry)
    assert gate.check_source(
        (ROOT / DRIVER).read_text()
        + "\nclass _L:\n    def mkdir(self, v):\n        self.name = v\n"
          "_L().mkdir(1)\n",
        path=DRIVER, entry=REGISTRY["files"][DRIVER]) == []
