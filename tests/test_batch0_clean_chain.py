"""Batch 0 driver side: BT0-01 freeze gate, BT0-02 passthrough, BT0-04 IO.

Strategy-agnostic fixtures only: no core imports, no strategy values, no
bars.  Ledger rows here are chain fixtures; their meaning is the core
repo's and is tested there.
"""
import hashlib
import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_SPEC = importlib.util.spec_from_file_location(
    "batch0_clean_chain", ROOT / "scripts" / "batch0_clean_chain.py")
b0 = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = b0
_SPEC.loader.exec_module(b0)


def _row(previous, label):
    row = {"fixture_label": label, "previous_record_sha256": previous}
    row["record_sha256"] = hashlib.sha256(json.dumps(
        row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()
    return row


class FreezeGateTests(unittest.TestCase):
    def test_bt0_01_current_tree_classified_and_new_chain_clean(self):
        self.assertEqual(b0.check_freeze_gate(), [])

    def test_bt0_01_injected_old_stack_imports_are_red(self):
        for source in (
                "from sd_trading_system.testing.dual_track_backtester import X",
                "from sd_trading_system.testing import replay_feed",
                "from scripts.ops import tp_replay",
                "from sd_trading_system.data_pipeline import market_store as ms",
                "from backtest.engine import X",
                "import run_local_validation",
                "import run_backtest",
                "import importlib",
                "__import__('tp_replay')",
                "x = 'sd_trading_system.testing.dual_track_backtester'",
                "from sd_trading_system.testing import *",
        ):
            self.assertTrue(b0.check_new_chain_source(source, filename="probe.py"),
                            source)
        self.assertEqual(b0.check_new_chain_source(
            "import json\nx = 1\n", filename="probe.py"), [])

    def test_bt0_01_unclassified_missing_and_unmarked_are_red(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copytree(ROOT / "scripts", root / "scripts",
                            ignore=shutil.ignore_patterns("__pycache__"))
            (root / "scripts" / "surprise.py").write_text("x = 1\n")
            self.assertTrue(any("unclassified" in p
                                for p in b0.check_freeze_gate(root)))
            (root / "scripts" / "surprise.py").unlink()
            (root / "scripts" / "run_backtest.py").unlink()
            self.assertTrue(any("frozen is not deleted" in p
                                for p in b0.check_freeze_gate(root)))
            shutil.copy(ROOT / "scripts" / "run_backtest.py",
                        root / "scripts" / "run_backtest.py")
            probe = root / "scripts" / "run_local_validation.py"
            probe.write_text(probe.read_text().replace(
                "mechanism_only_local_validation", "something_else"))
            self.assertTrue(any("isolation marker" in p
                                for p in b0.check_freeze_gate(root)))


class PassthroughAndLedgerTests(unittest.TestCase):
    def test_bt0_02_declaration_passthrough_verifies_hash_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "declaration.json"
            # R2: declaration_sha256 is the core canonical-JSON hash, so a
            # pretty-printed file keeps its identity; file bytes are named
            # separately.
            path.write_text(json.dumps({"fixture": True, "n": 1}, indent=2) + "\n")
            digest = hashlib.sha256(json.dumps(
                {"fixture": True, "n": 1}, sort_keys=True,
                separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
            ref = b0.declaration_ref(path, digest)
            self.assertEqual(ref["declaration_sha256"], digest)
            self.assertEqual(ref["declaration_file"], "declaration.json")
            self.assertNotEqual(ref["declaration_file_sha256"], digest)
            with self.assertRaises(b0.CleanChainError):  # file hash is not the pin
                b0.declaration_ref(path, ref["declaration_file_sha256"])
            self.assertNotIn(tmp, json.dumps(ref))
            for bad in ("0" * 64, digest[:12], "", digest.upper()):
                with self.assertRaises(b0.CleanChainError):
                    b0.declaration_ref(path, bad)

    def test_bt0_04_ledger_lands_separately_and_result_hash_is_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            result = out / "result.json"
            result.write_text('{"kind": "fixture guard artifact"}\n')
            before = hashlib.sha256(result.read_bytes()).hexdigest()
            ledger = out / "run_ledger.jsonl"
            first = _row(None, "one")
            self.assertEqual(b0.append_ledger_row(ledger, first)["rows"], 1)
            second = _row(first["record_sha256"], "two")
            self.assertEqual(b0.append_ledger_row(ledger, second)["rows"], 2)
            self.assertEqual(hashlib.sha256(result.read_bytes()).hexdigest(), before)
            with self.assertRaises(b0.CleanChainError):
                b0.append_ledger_row(result, _row(second["record_sha256"], "x"))

    def test_bt0_04_broken_chain_and_edited_row_are_red(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "run_ledger.jsonl"
            first = _row(None, "one")
            b0.append_ledger_row(ledger, first)
            with self.assertRaises(b0.CleanChainError):   # does not chain on
                b0.append_ledger_row(ledger, _row(None, "fork"))
            edited = _row(first["record_sha256"], "two")
            edited["fixture_label"] = "rewritten"
            with self.assertRaises(b0.CleanChainError):
                b0.append_ledger_row(ledger, edited)
            with self.assertRaises(b0.CleanChainError):
                b0.append_ledger_row(ledger, {"fixture_label": "no chain"})
            self.assertEqual(len(ledger.read_text().splitlines()), 1)


    def test_bt0_01_r2_relative_subprocess_nested_are_red(self):
        for source in ("from . import run_backtest\n",
                       "from .run_backtest import main\n",
                       "import subprocess\nsubprocess.run(['python', 'scripts/run_backtest.py'])\n",
                       "import os\nos.system('python scripts/run_backtest.py')\n",
                       "x = 'sd_trading_system.testing'\n"):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shutil.copytree(ROOT / "scripts", root / "scripts",
                            ignore=shutil.ignore_patterns("__pycache__"))
            (root / "scripts" / "nested").mkdir()
            (root / "scripts" / "nested" / "evil.py").write_text("import run_backtest\n")
            self.assertTrue(any("nested/evil.py" in p
                                for p in b0.check_freeze_gate(root)))

    def test_bt0_04_r2_edited_history_and_tail_removal_are_red(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "run_ledger.jsonl"
            first = _row(None, "one"); b0.append_ledger_row(ledger, first)
            second = _row(first["record_sha256"], "two")
            b0.append_ledger_row(ledger, second)
            lines = ledger.read_text().splitlines()
            edited = json.loads(lines[0]); edited["fixture_label"] = "EDITED"
            ledger.write_text(json.dumps(edited) + "\n" + lines[1] + "\n")
            with self.assertRaises(b0.CleanChainError):   # whole chain checked
                b0.append_ledger_row(ledger, _row(second["record_sha256"], "x"))
            ledger.write_text(lines[0] + "\n")            # tail removed
            with self.assertRaises(b0.CleanChainError):
                b0.append_ledger_row(ledger, _row(first["record_sha256"], "x"))


    def test_bt0_01_r3_bindings_pty_literals_and_script_surface(self):
        for source in (
                "import os as o\ncmd = 'python scripts/run_backtest.py'\no.system(cmd)\n",
                "from os import system\ncmd = 'x'\nsystem(cmd)\n",
                "from os import execv as e\ne('x', [])\n",
                "import pty\npty.spawn(['python', 'x.py'])\n",
                "import os\nf = os.system\n",
                "import multiprocessing\n",
                "x = 'run_backtest'\n",
                "_BANNED_PREFIXES = ('run_backtest',)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        self.assertEqual(b0.check_new_chain_source(
            "import json\nimport os\nx = os.environ\n",
            filename="scripts/newchain.py"), [])
        for name in ("evil.bash", "evil", "evil.zsh"):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                shutil.copytree(ROOT / "scripts", root / "scripts",
                                ignore=shutil.ignore_patterns("__pycache__"))
                (root / "scripts" / "nested").mkdir()
                (root / "scripts" / "nested" / name).write_text(
                    "python scripts/run_backtest.py\n")
                self.assertTrue(any(name in q and "unclassified" in q
                                    for q in b0.check_freeze_gate(root)), name)

    def test_bt0_02_r3_duplicate_keys_and_nan_refuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "d.json"
            good = {"fixture": True, "n": 1}
            digest = hashlib.sha256(json.dumps(
                good, sort_keys=True, separators=(",", ":"),
                ensure_ascii=False).encode()).hexdigest()
            path.write_text('{"fixture": false,' + json.dumps(good)[1:])
            with self.assertRaises(b0.CleanChainError):
                b0.declaration_ref(path, digest)
            path.write_text('{"a": {"b": 1, "b": 2}}')
            with self.assertRaises(b0.CleanChainError):
                b0.declaration_ref(path, digest)
            path.write_text('{"fixture": NaN}')
            with self.assertRaises(b0.CleanChainError):
                b0.declaration_ref(path, digest)


    def test_bt0_01_r4_process_mechanism_surface_is_red(self):
        for source in (
                "import asyncio\nasyncio.create_subprocess_exec(p)\n",
                "import asyncio\nasyncio.create_subprocess_shell(c)\n",
                "from asyncio import create_subprocess_shell as c\n",
                "loop.subprocess_exec(f)\n",
                "from concurrent.futures import ProcessPoolExecutor\n"
                "ProcessPoolExecutor().submit(f)\n",
                "import concurrent.futures as cf\ncf.ProcessPoolExecutor()\n",
                "import os\ngetattr(os, 'system')(cmd)\n",
                "import os\ngetattr(os, 'execv')(p, [p])\n",
                "import os\nos.__dict__['spawnv']\n",
                "import os\nf = os.execv\n",
                "import os\no = os\no.system(cmd)\n",
                "import helpers\nhelpers.run_backtest()\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("import json\nx = json.dumps({})\n",
                       "import asyncio\nasyncio.sleep(1)\n",
                       "from concurrent.futures import ThreadPoolExecutor\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)

    def test_bt0_04_r4_mixed_book_and_loose_anchor_are_red(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "runs.jsonl"
            first = _row(None, "one"); b0.append_ledger_row(ledger, first)
            other = {"trial_label": "t", "extra": 1,
                     "previous_record_sha256": first["record_sha256"]}
            other["record_sha256"] = hashlib.sha256(json.dumps(
                other, sort_keys=True, separators=(",", ":"),
                ensure_ascii=False).encode()).hexdigest()
            with self.assertRaises(b0.CleanChainError):   # second row shape
                b0.append_ledger_row(ledger, other)
            self.assertTrue(b0.verify_ledger_rows(
                [first, other],
                anchor={"rows": 2, "head_record_sha256": other["record_sha256"]}))
            self.assertTrue(b0.verify_ledger_rows(
                [first], anchor={"rows": 1.0,
                                 "head_record_sha256": first["record_sha256"]}))


    def test_bt0_01_r5_literal_lookup_surface_and_os_aliases_are_red(self):
        for source in (
                "import posix\nposix.system(cmd)\n",
                "import nt\nnt.fork()\n",
                "from posix import execv\n",
                "import _winapi\n",
                "import os\nos.__dict__.get('system')(cmd)\n",
                "import os\ndict.get(vars(os), 'system')\n",
                "import os\nobject.__getattribute__(os, 'system')(cmd)\n",
                "import os\n(o := os).system(cmd)\n",
                "import os, sys\no = sys if c else os\no.system(cmd)\n",
                "from operator import methodcaller\nimport os\n"
                "methodcaller('system', cmd)(os)\n",
                "import os\nglobals()['os'].system(cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("x = d.get('window')\n", "x = record.system\n",
                       "import os\nx = os.path.join(a, b)\n",
                       "import asyncio\nasyncio.sleep(1)\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r6_typed_bindings_are_red(self):
        for source in (
                "import os\nd = os.__dict__\nd.get('system')(cmd)\n",
                "import os\nd = os.__dict__\nd['system'](cmd)\n",
                "import os\ng = os.__dict__.get\ng('system')(cmd)\n",
                "import os\nga = object.__getattribute__\nga(os, 'system')(cmd)\n",
                "import os\ng = dict.get\ng(os.__dict__, 'system')(cmd)\n",
                "e = eval\ne(x)\n",
                "i = __import__\ni('os')\n",
                "import os\nmatch os:\n case o:\n  o.system(cmd)\n",
                "import os\nclass C:\n o = os\nC.o.system(cmd)\n",
                "import os\nclass C: pass\nc = C()\nc.o = os\nc.o.system(cmd)\n",
                "import os\ndef f(d=os.__dict__):\n return d.get('system')\n",
                "from operator import itemgetter\nimport os\n"
                "f = itemgetter('system')\nf(os.__dict__)(cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("d = {'window': 1}\ne = d\nx = e.get('window')\n",
                       "import os\nx = os.path.join(a, b)\n",
                       "e = len\nx = e(v)\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r7_scopes_stars_and_lookup_chains_are_red(self):
        for source in (
                "import os\nmatch (os,1,2):\n case (o,*r):\n  o.system(cmd)\n",
                "import os\nmatch (1,2,os):\n case (*r,o):\n  o.system(cmd)\n",
                "import os\nclass C:\n o,x=os,1\nC.o.system(cmd)\n",
                "import os\nclass C:\n if flag:\n  o=os\nC.o.system(cmd)\n",
                "import os\nclass C:\n for o in (os,):\n  pass\nC.o.system(cmd)\n",
                "import os\nclass C:\n (o:=os)\nC.o.system(cmd)\n",
                "import os\nclass C:\n match os:\n  case o:\n   pass\nC.o.system(cmd)\n",
                "class C:\n import os\nC.os.system(cmd)\n",
                "import os\nclass C:\n class D:\n  o,x=os,1\nC.D.o.system(cmd)\n",
                "from operator import getitem\nimport os\n"
                "getitem(os.__dict__,'system')(cmd)\n",
                "import operator, os\noperator.call(os.__dict__.get,'system')(cmd)\n",
                "import os\ns=setattr\ns(c,'o',os)\nc.o.system(cmd)\n",
                "import os\nmatch os:\n case object(system=s):\n  s(cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in (
                "import os\nclass C:\n ys=[o for o in (os,)]\nx=C.o.system\n",
                "import os\nclass C:\n global o\n o=os\nx=C.o.system\n",
                "from operator import getitem\nx=getitem(record.__dict__,'window')\n",
                "class C:\n a,b=1,2\nx=C.a\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r8_one_normaliser_per_kind_is_red(self):
        for source in (
                "import os\no,x=(t:=(os,1))\no.system(cmd)\n",
                "import os\no,x=(os,1) if f else (os,2)\no.system(cmd)\n",
                "import os\no,x=(os,)+(1,)\no.system(cmd)\n",
                "import os\nmatch (t:=(os,1)):\n case (o,_):\n  o.system(cmd)\n",
                "import os\nfrom contextlib import nullcontext as nc\n"
                "with nc(os) as o:\n o.system(cmd)\n",
                "import os\nr=reversed\nfor o in r((os,)):\n o.system(cmd)\n",
                "import os\nc.__dict__ |= {'o':os}\nc.o.system(cmd)\n",
                "import os\nc.__dict__={'o':os}\nc.o.system(cmd)\n",
                "import os\nfrom operator import methodcaller\n"
                "methodcaller('get','system')(os.__dict__)(cmd)\n",
                "import os\nfrom collections import UserDict\n"
                "UserDict.get(os.__dict__,'system')(cmd)\n",
                "import os\ngetattr(*(os,'system'))(cmd)\n",
                "import os\nsetattr(*(c,'o',os))\nc.o.system(cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("o,x=(t:=(record,1))\no.window\n",
                       "c.__dict__ |= {'window':1}\nc.window\n",
                       "getattr(*(record,'window'))\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r9_dstar_namespace_keeps_its_kind_is_red(self):
        for source in (
                "import os\nc.__dict__.update(**os.__dict__)\nc.system(cmd)\n",
                "import os\nd=os.__dict__\nc.__dict__.update(**d)\nc.system(cmd)\n",
                "import os\nc.__dict__.update(**os.__dict__.copy())\nc.system(cmd)\n",
                "import os\nd=c.__dict__\nd.update(**os.__dict__)\nc.system(cmd)\n",
                "import os\nc.__dict__.update(**{**os.__dict__})\nc.system(cmd)\n",
                "import os\nc.__dict__.update(**dict(os.__dict__))\nc.system(cmd)\n",
                "import os\ndict(**{**os.__dict__})['system'](cmd)\n",
                "import os\ndict.update(c.__dict__,**os.__dict__)\nc.system(cmd)\n",
                "import os\nfrom operator import methodcaller\n"
                "methodcaller('update',**os.__dict__)(c.__dict__)\nc.system(cmd)\n",
                "import os\nglobals().update(**os.__dict__)\nsystem(cmd)\n",
                "import os\nvars(c).update(**os.__dict__)\nc.system(cmd)\n",
                "import os\nc.__dict__.__ior__(os.__dict__)\nc.system(cmd)\n",
                "import os, operator\noperator.or_({},os.__dict__)['system'](cmd)\n",
                "import os\nd.update(**os.__dict__)\nd['system'](cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("c.__dict__.update(**record.__dict__)\nc.window\n",
                       "c.__dict__.update(**cfg)\nc.window\n",
                       "dict(**record.__dict__)['window']\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r10_constructed_object_keeps_its_kind_is_red(self):
        for source in (
                "import os\nos.__dict__.__ror__({})['system'](cmd)\n",
                "import os\nfrom types import SimpleNamespace\nSimpleNamespace(**os.__dict__).system(cmd)\n",
                "import os, argparse\nargparse.Namespace(**os.__dict__).system(cmd)\n",
                "import os\ntype('C',(),dict(**os.__dict__)).system(cmd)\n",
                "import os\ntype('C',(),dict(**os.__dict__))().system(cmd)\n",
                "import os\nfrom types import SimpleNamespace\nvars(SimpleNamespace(**os.__dict__))['system'](cmd)\n",
                "import os\ndict(list(os.__dict__.items()))['system'](cmd)\n",
                "import os\n{}.get('x',dict(**os.__dict__))['system'](cmd)\n",
                "import os\n{}.__class__(**os.__dict__)['system'](cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("from types import SimpleNamespace\nSimpleNamespace(**cfg).window\n",
                       "type('C',(),{'window':1}).window\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


    def test_bt0_01_r11_kind_travels_through_the_language_is_red(self):
        for source in (
                "import os\nC=type('C',(),dict(os.__dict__))\nclass D(C):\n pass\nD().system(cmd)\n",
                "import os\nC=type('C',(),dict(os.__dict__))\nclass D(C):\n def f(self):\n  return super().system(cmd)\n",
                "import os\nfrom collections import ChainMap\nChainMap({},os.__dict__).parents['system'](cmd)\n",
                "import os\nfrom collections import ChainMap\nChainMap(os.__dict__).new_child({})['system'](cmd)\n",
                "import os\ndict.fromkeys(['o'],os)['o'].system(cmd)\n",
                "import os\ndict(zip(os.__dict__.keys(),os.__dict__.values()))['system'](cmd)\n",
                "import os\nfrom types import SimpleNamespace\nSimpleNamespace().__class__(**os.__dict__).system(cmd)\n",
                "import os\ng={}.get\ng('x',dict(os.__dict__))['system'](cmd)\n",
                "import os\ndict(list(os.__dict__.items())*1)['system'](cmd)\n",
        ):
            self.assertTrue(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), source)
        for source in ("x=dict(zip(record.__dict__.keys(),record.__dict__.values()))['window']\n",
                       "C=type('C',(),{'window':1})\nclass D(C):\n pass\nD().window\n"):
            self.assertEqual(b0.check_new_chain_source(
                source, filename="scripts/newchain.py"), [], source)


if __name__ == "__main__":
    unittest.main()
