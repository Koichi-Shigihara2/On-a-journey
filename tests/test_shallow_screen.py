"""[[UNIVERSE-TWO-TIER-1]]: 浅い段の検査3つ（一覧が重ならない・実行の前後で深い段の出力のハッシュが同じ・浅い段専用の計算が無い）。"""
import ast
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.universe import shallow_screen as ss  # noqa: E402

SRC = ROOT / "src/universe/shallow_screen.py"


# ── 検査1: 一覧が重ならない ──
def test_universe_tiers_do_not_overlap():
    uni = ss.build_universe(["AAA", "bbb", "CCC"], {"BBB"})
    assert {u["ticker"] for u in uni if u["tier"] == "deep"} == {"BBB"}
    assert {u["ticker"] for u in uni if u["tier"] == "shallow"} == {"AAA", "CCC"}


def test_real_universe_has_no_deep_ticker_in_shallow_targets():
    deep = ss.deep_tickers()
    uni = ss.build_universe(ss.sp500_list(), deep)
    assert not ({u["ticker"] for u in uni if u["tier"] == "shallow"} & deep)
    assert len(deep) >= 80


# ── 検査2: 実行の前後で深い段の出力のハッシュが同じ ──
def _fake_repo(tmp_path):
    d = tmp_path / "common/sec_data/data/AAA"
    d.mkdir(parents=True)
    (d / "company_facts.json").write_text("{}", encoding="utf-8")
    (tmp_path / "docs/common/multiples").mkdir(parents=True)
    (tmp_path / "docs/common/multiples/AAA.json").write_text("{}", encoding="utf-8")
    return tmp_path


def test_fingerprint_detects_a_change_to_a_deep_file_only(tmp_path):
    repo = _fake_repo(tmp_path)
    a = ss.deep_fingerprint({"AAA"}, repo)
    (repo / "common/sec_data/data/BBB").mkdir(parents=True)          # 浅い段の銘柄のデータは数えない
    (repo / "common/sec_data/data/BBB/company_facts.json").write_text("{}", encoding="utf-8")
    assert ss.deep_fingerprint({"AAA"}, repo) == a
    (repo / "docs/common/multiples/AAA.json").write_text('{"x":1}', encoding="utf-8")
    assert ss.deep_fingerprint({"AAA"}, repo) != a


class _FakeFetcher:
    request_count = 3

    def __init__(self, data_dir=None):
        self.cik_cache = {}

    def fetch_company_facts(self, t, force_refresh=False):
        return None if t == "FAIL" else {"facts": {"us-gaap": {"x": 1}}} if t != "FOREIGN" else {"facts": {"ifrs-full": {}}}


def test_run_writes_only_its_outputs_and_records_failures(tmp_path, monkeypatch):
    from common.sec_data import layer3_builder as l3
    before = l3.DATA_DIR
    monkeypatch.setattr(ss, "deep_tickers", lambda path=None: {"DEEP"})
    monkeypatch.setattr(ss, "sp500_list", lambda path=None: ["DEEP", "OK1", "FAIL", "FOREIGN", "NOCIK"])
    monkeypatch.setattr(ss, "_cik_map", lambda: {"DEEP": "1", "OK1": "2", "FAIL": "3", "FOREIGN": "4"})
    monkeypatch.setattr(ss, "compute_row", lambda t, cik, tmp: {"ticker": t, "cik": cik, "status": "ok", "flags": []})
    info = ss.run(fingerprint=False, out_dir=tmp_path / "out", universe_path=tmp_path / "u.json", fetcher_factory=_FakeFetcher)
    assert l3.DATA_DIR == before                                   # 一時フォルダへの差し替えは戻る
    assert info["deep_skipped"] == 1 and info["targets"] == 4 and info["ok"] == 1 and info["failed"] == 3
    assert {f["ticker"]: f["reason"] for f in info["failures"]} == {
        "FAIL": ss.R_FETCH, "FOREIGN": ss.R_NO_ANNUAL_10K, "NOCIK": ss.R_NO_CIK}
    rows = json.loads((tmp_path / "out" / ss.SUMMARY_NAME).read_text(encoding="utf-8"))["rows"]
    assert "DEEP" not in {r["ticker"] for r in rows}                # 深い段は計算しない
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == [ss.RUN_NAME, ss.SUMMARY_NAME]


# ── 検査3: 浅い段専用の計算が無い（共通部品を呼ぶ・倍率・ROTCE・希薄化を自前で計算しない） ──
def test_shallow_uses_the_shared_parts_and_defines_no_metric_of_its_own():
    src = SRC.read_text(encoding="utf-8")
    for must in ("mu.compute(", "rotce.compute_ticker(", "share_count_change(", "build_ticker_store(", "calc_ttm_series("):
        assert must in src, must
    funcs = {n.name for n in ast.walk(ast.parse(src)) if isinstance(n, ast.FunctionDef)}
    assert funcs == {"deep_tickers", "sp500_list", "build_universe", "deep_fingerprint", "_r", "_flow", "_own_pctl",
                     "compute_row", "_one", "run", "_cik_map", "main"}, funcs
    # 倍率・ROTCE・希薄化の式をここに書かない（読んで並べるだけ）
    for banned in ("market_cap /", "/ tce", "ev_sales =", "ttm_net_income /"):
        assert banned not in src, banned


def test_shallow_does_not_persist_per_ticker_data():
    """銘柄ごとのデータをリポジトリに残さない（出力は要約・構成銘柄の一覧・実行の要約の3つだけ）"""
    src = SRC.read_text(encoding="utf-8")
    assert "tempfile.mkdtemp" in src and "shutil.rmtree(tmp" in src
    out = ROOT / "docs/value-monitor/universe_screen/data"
    if out.exists():
        assert sorted(p.name for p in out.iterdir()) == [ss.RUN_NAME, ss.SUMMARY_NAME]
        assert (out / ss.SUMMARY_NAME).stat().st_size < 2_000_000
