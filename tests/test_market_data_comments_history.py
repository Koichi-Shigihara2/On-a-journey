"""[[MARKETPULSE-REVIEW-EPIC-1]] 順3（型S: market_data.json の分割）の回帰テスト（2026-11-27）。

comments_history（各エントリが直近12件のAIコメントを丸ごと複製。ファイルの56%）は、各エントリの summary から作れる。
- 書き手は旧キーを書かない（collect_and_send.py の1か所）
- 移行のスクリプト（scripts/migrate_market_data_comments_history.py）は、198エントリが旧キー0・食い違い0で済んだので2026-11-29に削除した
- 画面（index.html）は前のエントリの summary から作る。旧キーは同じ push で消すので読まない（書き手のないキーを画面が読むと INV-5 が NG になる）
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "market" / "market_pulse"))
import collect_and_send as cs  # noqa: E402

def test_writer_no_longer_writes_comments_history(tmp_path, monkeypatch):
    monkeypatch.setattr(cs, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(cs, "JSON_PATH", str(tmp_path / "market_data.json"))
    monkeypatch.setattr(cs, "CSV_PATH", str(tmp_path / "market_data.csv"))
    sd = {"S&P500": {"value": 7000.0, "change": 1.0, "change_percent": 0.1, "volume_ratio": 1.0, "date": "2026-11-26"}}
    cs.save_data_to_json_and_csv("report A", sd, {"score": 50.0, "label": "NEUTRAL"})
    cs.save_data_to_json_and_csv("report B", sd, {"score": 51.0, "label": "NEUTRAL"})
    data = json.loads((tmp_path / "market_data.json").read_text(encoding="utf-8"))
    assert data and all("comments_history" not in e for e in data)
    assert data[-1]["summary"] == "report B"


def test_screen_derives_history_and_does_not_read_the_old_key():
    html = (ROOT / "docs" / "market-monitor" / "market-pulse" / "index.html").read_text(encoding="utf-8")
    assert "function commentsHistoryOf(d)" in html and "d.comments_history" not in html          # 書き手のないキーは読まない（INV-5）
    assert "const hist=commentsHistoryOf(d);" in html and "const hist=d.comments_history;" not in html
    # 履歴を持っていた最初のエントリの日（2026-06-24）より前は、これまでどおり履歴なし（表示を変えない）
    assert 'COMMENTS_HISTORY_FROM="2026-06-24"' in html
