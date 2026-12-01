"""tools/count_close.py（終業の数の数え方。2026-12-02に固定）の範囲の決まりを固定する。"""
import os
import subprocess
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "tools"))
import count_close as cc  # noqa: E402


def test_scope_rules():
    assert cc.is_test("tests/test_x.py") and cc.is_test("src/a/tests/b.py") and cc.is_test("src/subport/day_trade/test_logic.py")
    assert not cc.is_test("tools/sim/sim.py") and not cc.is_test("common/contest.py")
    assert cc.is_excluded_venv("venv/Lib/x.py") and not cc.is_excluded_venv("tools/venv_helper.py")


def test_counts_a_commit_by_blob_not_working_tree():
    c = cc.count("HEAD")
    assert c["prod_files"] > 100 and c["prod_lines"] > 50000 and c["test_files"] > 100
    out = subprocess.run([sys.executable, os.path.join(cc.REPO, "tools", "count_close.py"), "--rev", "HEAD"],
                         capture_output=True, text=True, encoding="utf-8").stdout
    assert f"{c['prod_lines']:,}行・{c['prod_files']}ファイル" in out
