"""JSONの書き込み（一時ファイル→置き換え）の1か所（[[DUPLICATE-RULES-ZERO-EPIC-1]] 規則10、2026-11-29）。

書き込み中にプロセスが中断しても、os.replace() は同一ファイルシステム内でアトミックな rename のため、
既存ファイルは最後まで完了した版のまま残る（中断時に破損した中間状態が観測されることはない）。
以前は common/market_data/fetcher.py と common/macro_data/fetcher.py に同じ実装が2つあった。両方ともここを呼ぶ。
"""
import json
import os
import tempfile
from typing import Any, Optional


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
