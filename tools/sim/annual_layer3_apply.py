"""parser の既存の年次ファイルに annual_layer3.replace_record を当てる（手元・SECは呼ばない。段3の試算と公開データの作り直し用）。
使い方: python tools/sim/annual_layer3_apply.py [TICKER ...]（省略時は annual_*.json のある全銘柄）"""
import glob
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, REPO)
os.chdir(REPO)

from common.sec_data import annual_layer3 as al  # noqa: E402
from common.sec_data.basis_mix import latest_annual_accn  # noqa: E402
from common.sec_data.quarterly_bs import _build_store  # noqa: E402

DATA_DIR = al.DATA_DIR


def regenerate(tickers=None):
    res = {}
    tickers = tickers or sorted(os.path.basename(d) for d in glob.glob(os.path.join(DATA_DIR, "*")) if glob.glob(os.path.join(d, "annual_*.json")))
    for t in tickers:
        paths = sorted(glob.glob(os.path.join(DATA_DIR, t, "annual_*.json")))
        store = _build_store(t)
        if not store or not paths:
            continue
        n = 0
        basis = latest_annual_accn(store)         # 段4: 最新の 10-K の申告の年の改訂も置き換える
        for p in paths:
            with open(p, encoding="utf-8") as fh:
                rec = json.load(fh)
            before = json.dumps(rec, sort_keys=True)
            ch = al.replace_record(rec, store, al.frozen_fields(t, rec.get("period")), basis, t)
            if ch or json.dumps(rec, sort_keys=True) != before:       # 値を変えない印（known_error_marks）だけの更新も書く
                with open(p, "w", encoding="utf-8") as fh:
                    json.dump(rec, fh, ensure_ascii=False, indent=2)
                n += len(ch)
        if n:
            res[t] = n
    return res


if __name__ == "__main__":
    out = regenerate([a.upper() for a in sys.argv[1:]] or None)
    print(f"置き換えたセル {sum(out.values())}（{len(out)}銘柄）")
    for t, n in sorted(out.items()):
        print(f"  {t}: {n}")
