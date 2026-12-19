"""JSONの書き込み（一時ファイル→置き換え）の1か所（[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則10、2026-11-29）。

書き込み中にプロセスが中断しても、os.replace() は同一ファイルシステム内でアトミックな rename のため、
既存ファイルは最後まで完了した版のまま残る（中断時に破損した中間状態が観測されることはない）。
以前は common/market_data/fetcher.py と common/macro_data/fetcher.py に同じ実装が2つあった。両方ともここを呼ぶ。
"""
import json
import os
import re
import tempfile
from typing import Any, Dict, Optional


def atomic_write_json(path: str, payload: Any, indent: Optional[int] = 2) -> None:
    """tempfile→os.replace()でアトミックに書く（UTF-8・ensure_ascii=False・既定は indent=2。indent=None なら1行にまとめる）。親フォルダが無ければ作る。"""
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".tmp_", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=indent, **({"separators": (",", ":")} if indent is None else {}))
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.remove(tmp_path)
        except OSError:
            pass
        raise


def load_json_or_default(path: str, default: Any) -> Any:
    """JSONを読む。無い・壊れているときは default の写しを返す（壊れているときは警告を出す）。
    以前は common/market_data/fetcher.py と common/macro_data/fetcher.py に同じ実装が2つあった（2026-12-19 に1か所へ）。"""
    if not os.path.exists(path):
        return json.loads(json.dumps(default))
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"   [WARN] {path} 読み込み失敗（初期値で継続）: {e}")
        return json.loads(json.dumps(default))


def extract_json_from_response(text: str) -> Dict[str, Any]:
    """AI の返答から JSON の本体を取り出す（```json ブロックを優先し、無ければ最初の { から最後の } まで）。
    以前は src/tail の kpi_proposer・quarterly_review_generator・text_kpi_extractor に同じ実装が3つあった（2026-12-19 に1か所へ）。"""
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", text, re.DOTALL)
    if m:
        return json.loads(m.group(1))
    start = text.find("{")
    end = text.rfind("}") + 1
    if start >= 0 and end > start:
        return json.loads(text[start:end])
    raise ValueError(f"JSONが見つかりません: {text[:300]}")
