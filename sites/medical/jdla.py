"""
日本歯科技工所協会 (JDLA) 会員紹介 (www.jdla.gr.jp/members/)

取得対象:
    会員紹介ページに載る全会員 (正会員一覧 + 名誉・功労会員一覧)。2026-12 時点で 95 件
    (正会員 約86 / 名誉・功労会員 約9)。

取得フロー:
    1. 引数 url (会員紹介) を取得。全会員が 1 ページの ul.card-list > li.card に並ぶ
       (ページ送り無し。タブ切替・企業検索は JS フィルタのみ)
       - 名称: h2.card-title em / 所在エリア (都道府県+市区町村): h2.card-title small
       - 取り扱い品種: ul.varieties li
       - 支部・よみがな: li.card[data-json] (JSON 配列 [0]名称 [1]支部 [2]よみがな ...)
    2. 各カードのリンク先 詳細ページ (/members/NNN/) を取得し、
       table.tbl01 (創立 / 従業員数 / 代表者 / 所在地 / TEL / FAX / WEBサイト) を読む。
       1 件取得ごとに即 yield。
    名誉・功労会員は個人 (例: 「名誉会員　松浦 賢治」) で、詳細ページにも氏名以外の情報が無い。
    small には「東支部名誉会員」が入るため、会員区分・支部として扱い住所系は空にする。

取得しないフィールド:
    - 詳細ページのPR文・メッセージ・特長説明 (長文の自由記述のため著作権リスクで除外)

利用規約:
    サイト内に利用規約ページは無く (プライバシーポリシーのみ)、スクレイピングを禁止する記載は無い。

実行方法:
    python scripts/sites/medical/jdla.py
    python bin/run_flow.py --site-id jdla
"""

import json
import logging
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

logger = logging.getLogger(__name__)

_PREF_RE = re.compile(r"^(東京都|北海道|(?:京都|大阪)府|.{2,3}県)")
_ZIP_RE = re.compile(r"〒?\s*(\d{3})[-－ー‐]?(\d{4})\s*")
_KANA_RE = re.compile(r"^[ぁ-んァ-ヶー・\s　]+$")
_POS_RE = re.compile(r"(社長|取締役|代表|会長|所長|理事|院長|社員|CEO|オーナー|経営者)")
_DETAIL_RE = re.compile(r"/members/\d+/?$")


def _text(el) -> str:
    return el.get_text(" ", strip=True) if el else ""


def _split_pref(s: str) -> tuple[str, str]:
    m = _PREF_RE.match(s)
    if not m:
        return "", s
    return m.group(1), s[m.end():].strip()


def _split_rep(raw: str) -> tuple[str, str]:
    """「代表取締役社長 古屋 裕康（ふるや ひろやす）」→ (役職, 氏名)"""
    raw = re.sub(r"[（(][^）)]*[）)]", "", raw).strip()
    tokens = raw.split()
    pos = []
    while len(tokens) > 1 and _POS_RE.search(tokens[0]):
        pos.append(tokens.pop(0))
    return " ".join(pos), " ".join(tokens)


def _normalize_date(raw: str) -> str:
    m = re.search(r"(\d{4})年\s*(\d{1,2})月(?:\s*(\d{1,2})日)?", raw)
    if not m:
        m2 = re.search(r"(\d{4})年", raw)
        return m2.group(1) if m2 else raw
    y, mo, d = m.group(1), int(m.group(2)), m.group(3)
    return f"{y}-{mo:02d}-{int(d):02d}" if d else f"{y}-{mo:02d}"


class JdlaScraper(StaticCrawler):
    """日本歯科技工所協会 会員紹介スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["市区町村", "FAX", "取り扱い品種", "支部", "会員区分", "詳細ページURL"]

    def parse(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            raise RuntimeError(f"一覧取得失敗: {url}")

        seen = set()
        for card in soup.select("ul.card-list li.card"):
            a = card.find("a", href=True)
            if not a or not _DETAIL_RE.search(a["href"]):
                continue
            detail_url = urljoin(url, a["href"])
            if detail_url in seen:
                continue
            seen.add(detail_url)

            name = _text(card.select_one(".card-title em"))
            area = _text(card.select_one(".card-title small"))
            varieties = [_text(li) for li in card.select("ul.varieties li") if _text(li)]

            try:
                dj = json.loads(card.get("data-json") or "[]")
            except ValueError:
                dj = []
            branch = dj[1].strip() if len(dj) > 1 and isinstance(dj[1], str) else ""
            kana = dj[2].strip() if len(dj) > 2 and isinstance(dj[2], str) else ""
            if not _KANA_RE.match(kana):
                kana = ""
            if not name and dj:
                name = str(dj[0]).strip()

            m = re.match(r"^(名誉会員|功労会員)", name)
            if m:
                member_type = m.group(1)
                pref, city = "", ""
            else:
                member_type = "正会員"
                pref, city = _split_pref(area)

            info = {}
            dsoup = self.get_soup(detail_url)
            if dsoup is not None:
                for tr in dsoup.select("table.tbl01 tr"):
                    th, td = tr.find("th"), tr.find("td")
                    if th and td:
                        info[_text(th)] = _text(td)
            else:
                logger.warning(f"詳細取得失敗: {detail_url}")

            full_addr = info.get("所在地", "")
            post_code = ""
            zm = _ZIP_RE.match(full_addr)
            if zm:
                post_code = f"{zm.group(1)}-{zm.group(2)}"
                full_addr = full_addr[zm.end():].strip()
            a_pref, addr = _split_pref(full_addr)
            pref = pref or a_pref

            pos_nm, rep_nm = _split_rep(info.get("代表者", ""))
            hp = info.get("WEBサイト", "")
            if not hp and dsoup is not None:
                link = dsoup.select_one('table.tbl01 a[href^="http"]')
                hp = link["href"] if link else ""

            yield {
                Schema.URL: detail_url,
                Schema.NAME: name,
                Schema.NAME_KANA: kana,
                Schema.PREF: pref,
                Schema.POST_CODE: post_code,
                Schema.ADDR: addr,
                Schema.TEL: info.get("TEL", ""),
                Schema.REP_NM: rep_nm,
                Schema.POS_NM: pos_nm,
                Schema.EMP_NUM: info.get("従業員数", ""),
                Schema.OPEN_DATE: _normalize_date(info.get("創立", "")) if info.get("創立") else "",
                Schema.HP: hp,
                "市区町村": city,
                "FAX": info.get("FAX", ""),
                "取り扱い品種": ",".join(varieties),
                "支部": branch,
                "会員区分": member_type,
                "詳細ページURL": detail_url,
            }


if __name__ == "__main__":
    scraper = JdlaScraper()
    scraper.execute("https://www.jdla.gr.jp/members/")

    print("\n" + "=" * 40)
    print("📊 実行結果サマリ")
    print("=" * 40)
    print(f"  出力ファイル:   {scraper.output_filepath}")
    print(f"  取得件数:       {scraper.item_count}")
    print(f"  観測カラム数:   {len(scraper.observed_columns)}")
    print("=" * 40)
