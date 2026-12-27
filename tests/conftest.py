"""テスト共通の設定。

[[MARKETDATA-DAILY-CLOSE-NONE-RECUR-1]]（2026-09-30）: fetch_daily_prices()は終値の無い足を数分おきに取り直し、
最後にyf.Ticker().history()を試す。テストでは待ち時間とネットワークアクセスが発生しないよう、既定で
取り直しを0回にし、別経路の取得を空にする。取り直しそのものを確かめるテストは引数で回数・待ち時間を渡す。

[[TEST-SYSMODULES-MOCK-LEAK-1]]（2026-10-07）: 収集の完了時点で、TANUKI VALUATIONの依存モジュールが
sys.modules上でMagicMockのまま残っていないかを確かめる。残っていると、以後のテストの実行時のimport
（core_calculator.py内の`from data_fetcher import ...`等）が本物ではなくMagicMockを受け取り、
比較を伴わないテストは本物のコードを実行せずに成功しうる。スタブが要るテストは
`_tanuki_pipeline_stub.load_stubbed_pipeline()`を使う（スタブはpipelineのimportの間だけ入れて戻す）。
"""
import os
import sys
from unittest import mock

import pytest

# [[EXTERNAL-API-CLIENT-UNIFY-1]]（2026-10-24）: SECの User-Agent は環境変数 SEC_USER_AGENT_EMAIL から作り、無ければ止まる。
# テストは本物のSECを呼ばないが、呼び出し口（common/external_api.sec_get）を通るテストのために試験用の値を入れる
os.environ.setdefault("SEC_USER_AGENT_EMAIL", "tests@example.invalid")

# [[AI-USAGE-LOG-1]]（2026-12-18）: Grok の使用量の記録（common/ai_usage）をテストがリポジトリに書かないよう、一時の場所に向ける
import tempfile  # noqa: E402
os.environ.setdefault("AI_USAGE_LOG_DIR", tempfile.mkdtemp(prefix="ai_usage_test_"))

_NO_MOCK_MODULES = ("data_fetcher", "core_calculator", "validator", "growth_sanity", "xlrd")


def pytest_collection_finish(session):
    leaked = [n for n in _NO_MOCK_MODULES if isinstance(sys.modules.get(n), mock.NonCallableMock)]
    if leaked:
        pytest.exit(
            "[TEST-SYSMODULES-MOCK-LEAK-1] 収集の完了時点でsys.modulesにMagicMockが残っている: "
            + ", ".join(leaked)
            + "（スタブはtests/_tanuki_pipeline_stub.pyのload_stubbed_pipeline()で入れ、終わったら戻す）",
            returncode=1,
        )


@pytest.fixture(autouse=True)
def _no_close_retry_network(monkeypatch):
    try:
        from common.market_data import fetcher
    except Exception:
        return
    monkeypatch.setattr(fetcher, "CLOSE_RETRY_ATTEMPTS", 0)
    monkeypatch.setattr(fetcher, "CLOSE_RETRY_WAIT_SEC", 0)
    monkeypatch.setattr(fetcher, "_history_bars_single", lambda symbol, start: [])
    monkeypatch.setattr(fetcher, "_futures_contract", lambda symbol: None)


# [[LAYER3-RETENTION-ANCHOR-1]]（2026-12-27）: 保持期間の起点は銘柄の入口（build_raw_table・build_ticker_store）が company_facts から決める。
# 入口を通らず中の関数（_process_entries・extract_field_raw_entries など）を直に呼ぶテストは、起点を「今日」にそろえて従来と同じ動きにする
# （本番の経路は今日に戻さない。起点が無いときにエラーになることは tests/test_retention_anchor.py が確かめる。`no_default_anchor` の印で外せる）
@pytest.fixture(autouse=True)
def _default_retention_anchor(request):
    if request.node.get_closest_marker("no_default_anchor"):
        yield
        return
    import datetime as _dt
    from common.sec_data.retention import anchor_scope
    with anchor_scope(anchor=_dt.date.today().isoformat()):
        yield


def pytest_configure(config):
    config.addinivalue_line("markers", "no_default_anchor: 保持期間の起点を今日にそろえる既定の設定を外す（LAYER3-RETENTION-ANCHOR-1）")
