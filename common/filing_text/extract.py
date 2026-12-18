"""SEC の 10-K・10-Q の本文から節を切り出す1か所（[[STONKS-DEFICIT-REALITY-EPIC-1]] ③、2026-12-17）。

以前は src/tail/sec_items_fetcher.py（節の切り出し）と src/tail/sec_ctrl_fetcher.py（HTML の除去）にあった。
中身は変えずに移した（TAIL の抜粋が変わらないように）。
"""
import re
from typing import Any, Dict, List, Optional, Tuple

def strip_html(html: str) -> str:
    text = re.sub(r"<style[^>]*>.*?</style>", " ", html, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r"<script[^>]*>.*?</script>", " ", text, flags=re.DOTALL | re.IGNORECASE)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"&nbsp;",  " ", text)
    text = re.sub(r"&amp;",   "&", text)
    text = re.sub(r"&lt;",    "<", text)
    text = re.sub(r"&gt;",    ">", text)
    text = re.sub(r"&#\d+;",  " ", text)
    text = re.sub(r"\s{3,}",  "\n", text)
    # 文の途中の改行（タグの境目に元の改行・空白が続いて「\n」になったもの。ONDS の見出し「Investing⏎in our common⏎stock…」）を空白に戻す。
    # 前の行が文の終わり・コロン・閉じ括弧で終わらず、次の行が小文字で始まるときだけ（見出し・項目・表の行は大文字か記号で始まるので触れない）。
    # 1文字を1文字に替えるので、節の長さ（chars）は変わらない（2026-12-18）
    text = re.sub(r"(?<=[^\s.!?:;\"”’)\]])\n(?=[a-z])", " ", text)
    return text.strip()


# [[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]] 方針Y: 見出し語・アンカー語の
# リテラル単語を受け取り、文字間に任意で`\s?`を挟んだ正規表現パターン
# 文字列を生成する汎用ヘルパー。APGEの実データ調査（STEP1〜3再調査）で、
# 単語内スペース混入は"1a"・"discussion"に限らず"Item"（同一文書内で
# `Ite  m`/`It  em`/`I  tem`と3通りの異なる位置で発生）・"PART"・
# "Risk"・"Management"・"Legal"・"OTHER"など、ITEM_CONFIGSが参照する
# 見出し語・アンカー語全般に及び、しかも分断位置が単語ごとに固定でない
# （同じ単語でも出現箇所ごとに位置が変わる）ことが判明した。個別の
# 分断位置を都度パッチする方式（案A'）では際限のない後追い対応になる
# ため、対象語彙を文字単位で汎用的に緩めるこのヘルパーへ統一する。
# 対象はitem_re/anchor_re/next_res/restrict_after_reが参照する見出し語・
# アンカー語に限定し、本文中の任意の単語を無差別に緩めるものではない。
def _fw(word: str) -> str:
    """見出し語・アンカー語1単語を、文字間に任意で`\\s?`を挟んだ正規表現
    パターン文字列へ変換する（1文字語はそのまま、no-op）。"""
    return r"\s?".join(re.escape(ch) for ch in word)


# [[TAIL-SEC-ITEMS-1]] STEP2-Bパイロットで発見・修正: 単純な`part\s+ii\b`は
# 文書末尾の証明書・脚注等にある「Part II, Item 5. Other Information」等の
# 他filingへのクロスリファレンスにも一致してしまい、`matches[-1]`（最終
# 出現位置）がそのクロスリファレンス位置になり本来のPart II区切りより
# 後ろに来てしまう実例（PLTR 2026-03-31 10-Qで発生、risk_factors・
# legal_proceedingsの抽出が失敗）を確認した。実際のPart II区切り見出しは
# 目次・本文とも必ず"OTHER INFORMATION"が直後（記号・空白のみを挟んで）に
# 続くのに対し、クロスリファレンスは"Part II, Item N. ..."のように
# 番号付きItem名を挟むため、この一致パターンで区別できる。
#
# [[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]] APGEの10-Qでは実際の本文Part II
# 境界見出しの"OTHER"自体が`OTH  ER`と分断されており、無印字用対応前は
# このパターンが本文境界に一致していなかった（TOC側の一致に偶然救われて
# いた）。_fw()経由に統一して解消。
_PART2_RE = re.compile(
    r"(?i)" + _fw("part") + r"\s+" + _fw("ii") + r"[\.\-\s]{1,5}"
    + _fw("other") + r"\s+" + _fw("information")
)


SECTION_PATTERNS: Dict[str, Dict[str, Any]] = {
    "risk_factors": {
        "annual_item_re":  re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("1a") + r"[\.\s]"),
        "annual_next_res": [
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("1b") + r"[\.\s]"),
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("2") + r"[\.\s]"),
        ],
        "annual_anchor_re": re.compile(r"(?i)" + _fw("risk") + r"\s+" + _fw("factors")),
        "quarterly_item_re":  re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("1a") + r"[\.\s]"),
        "quarterly_next_res": [re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("2") + r"[\.\s]")],
        "quarterly_anchor_re": re.compile(r"(?i)" + _fw("risk") + r"\s+" + _fw("factors")),
        "quarterly_restrict_after_re": _PART2_RE,
    },
    "legal_proceedings": {
        "annual_item_re":  re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("3") + r"[\.\s]"),
        "annual_next_res": [re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("4") + r"[\.\s]")],
        "annual_anchor_re": re.compile(r"(?i)" + _fw("legal") + r"\s+" + _fw("proceedings")),
        "quarterly_item_re":  re.compile(
            r"(?i)" + _fw("item") + r"\s+" + _fw("1") + r"[\.\s](?!a|b|c)"
        ),
        "quarterly_next_res": [re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("1a") + r"[\.\s]")],
        "quarterly_anchor_re": re.compile(r"(?i)" + _fw("legal") + r"\s+" + _fw("proceedings")),
        "quarterly_restrict_after_re": _PART2_RE,
    },
    "mda": {
        "annual_item_re":  re.compile(
            r"(?i)" + _fw("item") + r"\s+" + _fw("7") + r"[\.\s](?!a)"
        ),
        "annual_next_res": [
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("7a") + r"[\.\s]"),
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("8") + r"[\.\s]"),
        ],
        "annual_anchor_re": re.compile(
            r"(?i)" + _fw("management") + r".{0,3}s\s+" + _fw("discussion")
            + r"\s+" + _fw("and") + r"\s+" + _fw("analysis")
        ),
        "quarterly_item_re":  re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("2") + r"[\.\s]"),
        "quarterly_next_res": [
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("3") + r"[\.\s]"),
            re.compile(r"(?i)" + _fw("item") + r"\s+" + _fw("4") + r"[\.\s]"),
        ],
        "quarterly_anchor_re": re.compile(
            r"(?i)" + _fw("management") + r".{0,3}s\s+" + _fw("discussion")
            + r"\s+" + _fw("and") + r"\s+" + _fw("analysis")
        ),
        "quarterly_restrict_after_re": None,  # MD&AはPart I側、anchor確認のみで十分（STEP1確認済み）
    },
}

_TOC_PAGENUM_RE = re.compile(r"\n\s*\d{1,4}\s*\n")

# [[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]] 見出しテキスト自体への単語内スペース
# 混入（APGE "Item 1  A."・"Discussio  n"）対応。半角スペース/タブの連続
# （2個以上）のみを1個へ圧縮した正規化ビューを、マッチング専用に生成する。
# 改行は圧縮対象に含めない（_TOC_PAGENUM_RE等の改行依存判定を壊さないため）。
# 元テキストの内容・改行・書式は一切変更せず、正規化ビューとその
# インデックスマッピングを別途保持するのみ。
_WS_RUN_RE = re.compile(r"[ \t]{2,}")


def _normalize_ws_view(text: str) -> Tuple[str, List[int]]:
    """連続する半角スペース/タブを1個へ圧縮した正規化ビューと、正規化後
    インデックス→元テキストインデックスのマッピング配列を返す。

    マッピング配列`orig_pos`は長さ`len(normalized)+1`で、`orig_pos[i]`は
    正規化ビュー上のインデックス`i`に対応する元テキストのインデックス
    （末尾`orig_pos[len(normalized)]`は`len(text)`のセンチネル、スライス
    終端の変換に使う）。圧縮された1個のスペースは、その圧縮区間の元テキスト
    上の開始位置にマッピングする。
    """
    norm_chars: List[str] = []
    orig_pos: List[int] = []
    last = 0
    for m in _WS_RUN_RE.finditer(text):
        for offset, ch in enumerate(text[last:m.start()]):
            norm_chars.append(ch)
            orig_pos.append(last + offset)
        norm_chars.append(" ")
        orig_pos.append(m.start())
        last = m.end()
    for offset, ch in enumerate(text[last:]):
        norm_chars.append(ch)
        orig_pos.append(last + offset)
    orig_pos.append(len(text))
    return "".join(norm_chars), orig_pos


def _looks_like_toc_entry(norm_text: str, start: int, next_res: List[re.Pattern],
                           window: int = 100) -> bool:
    """目次(TOC)エントリらしいかを判定する（[[TAIL-SEC-ITEMS-1]] STEP1調査:
    `Item 1A.\\nRisk Factors\\n12\\nItem 1B.\\n...`のように、タイトル直後に
    裸のページ番号、その直後に次Itemマーカーが続くパターンが目次特有と判明）。

    [[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]] `norm_text`は正規化ビュー、
    `start`は正規化ビュー上のインデックス（呼び出し元`extract_item_section()`
    と同じ座標系で統一し、変換を一箇所に集約する）。
    """
    tail = norm_text[start:start + window]
    m = _TOC_PAGENUM_RE.search(tail)
    if not m:
        return False
    after = start + m.end()
    probe = norm_text[after:after + 60]
    return any(nre.match(probe) for nre in next_res)


# 次の見出しに見えて実は本文中の相互参照（「see Item 1B」「included in Part II, Item 8」）の手前の形。
# 見出しの「PART II」は改行で分かれるので、同じ行で続くものだけを参照とみなす
_CROSS_REF_BEFORE_RE = re.compile(r'(?i)(?:\b(?:in|see|under|to|of|with|and|the|from|within|as|titled|entitled|captioned|caption|section|sections|including|also)\s+|\bpart\s+i{1,2}(?:,\s*|[ \t]+)|[,(“‘]\s*|\s"\s*)$')


def _section_end(norm_text: str, start: int, next_res: List[re.Pattern]) -> Optional[int]:
    """相互参照を飛ばした、次の見出しの位置（無ければ None）。"""
    end = None
    for nre in next_res:
        for m in nre.finditer(norm_text, start + 200):
            if _CROSS_REF_BEFORE_RE.search(norm_text[max(0, m.start() - 40):m.start()]):
                continue
            if end is None or m.start() < end:
                end = m.start()
            break
    return end


def extract_item_section(text: str, item_re: re.Pattern, next_res: List[re.Pattern],
                          anchor_re: re.Pattern,
                          restrict_after_re: Optional[re.Pattern] = None,
                          anchor_window: int = 3000,
                          max_chars: int = 20000,
                          skip_cross_refs: bool = True) -> Tuple[Optional[int], str]:
    """
    Itemセクションを抽出する汎用関数（`sec_ctrl_fetcher.py::_extract_item4_ctrl()`
    の一般化版、[[TAIL-SEC-ITEMS-1]]）。

    1. `restrict_after_re`指定時、その最終出現位置より前を候補から除外する
       （10-Qの`PART II`境界指定用。Part Iの同一Item番号との衝突回避）
    2. `item_re`の全出現位置のうち、目次エントリ（`_looks_like_toc_entry()`）
       を除外する
    3. 残った候補のうち、区間先頭`anchor_window`文字以内に`anchor_re`が
       一致する最初の候補を採用し、次の`next_res`いずれかの一致位置まで を
       本文とする（一致がなければmax_chars*3を上限とする）

    [[TAIL-SEC-ITEMS-APGE-WHITESPACE-1]] `item_re`/`anchor_re`/`next_res`/
    `restrict_after_re`のマッチングは全て`_normalize_ws_view()`が生成する
    正規化ビュー（連続空白1個圧縮）に対して行う。位置ずれを防ぐため、
    候補選定（TOC判定・next_res探索・anchor判定）も一貫して正規化ビューの
    インデックスで行い、採用が確定した最後（開始位置・スライス境界）でのみ
    元テキストのインデックスへ変換してスライス・戻り値算出を行う（返す
    テキストは元テキストそのもの、正規化はマッチング専用）。

    Returns:
        (採用した候補の開始位置（元テキスト基準） or None, 抽出テキスト
        （元テキストからのスライス、max_chars上限）)
        該当なしの場合は (None, "")
    """
    norm_text, orig_pos = _normalize_ws_view(text)

    search_start = 0
    if restrict_after_re:
        matches = list(restrict_after_re.finditer(norm_text))
        if matches:
            search_start = matches[-1].start()

    starts = [m.start() for m in item_re.finditer(norm_text) if m.start() >= search_start]
    if not starts:
        return None, ""

    for s in starts:
        if _looks_like_toc_entry(norm_text, s, next_res):
            continue
        if skip_cross_refs and _CROSS_REF_BEFORE_RE.search(norm_text[max(0, s - 40):s]):
            continue        # 前の Item の本文中の相互参照（「Refer to Item 1A. Risk Factors」「included in Part I, Item 1A」）を開始にしない（2026-12-18、10-K 13本で節の頭が Item 1 の途中になっていた）
        end = None
        for nre in next_res:
            m = nre.search(norm_text, s + 200)
            if m and (end is None or m.start() < end):
                end = m.start()
        if end is None:
            end = s + max_chars * 3
        end = min(end, len(norm_text))
        segment = norm_text[s:end]
        if anchor_re.search(segment[:anchor_window]):
            if skip_cross_refs:     # 開始の選び方は上のまま。終わりだけ、本文中の相互参照（「see Item 8」）を飛ばして見出しの Item だけを境目にする
                end = _section_end(norm_text, s, next_res)
                end = min(end if end is not None else s + max_chars * 3, len(norm_text))
            orig_s = orig_pos[s]
            orig_end = orig_pos[end]
            return orig_s, text[orig_s:orig_end][:max_chars]

    return None, ""


# --- 内部統制の節（10-Q の Item 4・10-K の Item 9A「Controls and Procedures」）---
# 以前は src/tail/sec_ctrl_fetcher.py にあった（2026-12-17 に中身を変えずに移した。TAIL の ctrl は保存を読むだけ）。
CONTROLS_CHARS = 6000


_ITEM_ANY_RE = re.compile(r"(?i)\bitem\s+\d{1,2}[ab]?[\.\s]")


def _controls_toc_entry(text: str, start: int) -> bool:
    """目次の行らしいか（見出しの直後 300 文字に「Part II」か、別の Item の見出しが3つ以上続く）。"""
    head = text[start:start + 300]
    return bool(re.search(r"(?i)part\s+ii\b", head)) or len(_ITEM_ANY_RE.findall(head)) >= 3


def extract_item4_ctrl(text: str, max_chars: int = CONTROLS_CHARS) -> str:
    """
    Part I Item 4 「Controls and Procedures」セクションを抽出する。
    10-Q には Part II Item 4 (Mine Safety) も存在するため、
    「Controls and Procedures」を含むもっとも長い Item 4 区間を選ぶ。
    目次の行（先頭の「Item 4. Controls and Procedures 37 PART II …」）は候補から外す。
    以前の ctrl は、書類（HTML）が大きいときに前の 35% を捨てて目次を避けていた（HTML の大きさは保存の本文からは分からない）。
    同じ結果になることを、保存してある TAIL の ctrl の抜粋28本（10-Q）で確かめた（2026-12-17）。
    """
    item4_re   = re.compile(r"(?i)item\s+4[\.\s]")
    item5_re   = re.compile(r"(?i)item\s+5[\.\s]")
    ctrl_re    = re.compile(r"(?i)controls?\s+and\s+procedures?")

    starts = [m.start() for m in item4_re.finditer(text) if not _controls_toc_entry(text, m.start())]
    if not starts:
        return ""

    best_text  = ""
    best_len   = 0
    for s in starts:
        m_end = item5_re.search(text, s + 200)
        end   = m_end.start() if m_end else s + max_chars * 3
        segment = text[s:end]
        if ctrl_re.search(segment) and len(segment) > best_len:
            best_len  = len(segment)
            best_text = segment

    if not best_text:
        best_text = text[starts[0]:starts[0] + max_chars * 2]

    return best_text[:max_chars]


def extract_item9a_ctrl(text: str, max_chars: int = CONTROLS_CHARS) -> str:
    """10-K の Part II Item 9A「Controls and Procedures」を抽出する。無ければ空（本文の先頭で代えない）。
    「Item 9A」の直後に見出しがある箇所のうち、後ろに「Item 9B」が続く（目次の行より離れている）最後のものを選ぶ
    （目次と本文中の参照は本体より前にあり、署名・証明書の中の参照には Item 9B が続かない）。"""
    head_re = re.compile(r"(?i)item\s*9\s*a\b[\s\.\:\-\u2013\u2014]{0,10}controls?\s+and\s+procedures?")
    end_re  = re.compile(r"(?i)item\s*9\s*b\b")
    best = ""
    for m in head_re.finditer(text):
        m_end = end_re.search(text, m.end())
        if m_end and m_end.start() - m.start() >= 200:
            best = text[m.start():min(m_end.start(), m.start() + max_chars)]
    return best


def extract_controls(document: str, form: str) -> str:
    """保存する内部統制の節。10-K は Item 9A（無ければ空）、10-Q は Item 4。"""
    return extract_item9a_ctrl(document) if form == "10-K" else extract_item4_ctrl(document)
