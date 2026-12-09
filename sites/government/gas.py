"""
日本ガス協会 ガス事業者検索 — 一般ガス導管事業者 (都市ガス事業者) の供給区域

取得対象:
    一般ガス導管事業者一覧 (ルート url 配下の ichiran/) に掲載された全事業者 (約189社)。
    事業者名 / 供給区域の都道府県 / 供給区域 (市町村名) / 事業者URL を取得する。
    併せて本社所在地・電話番号 (構造化情報) も取得する。

取得フロー:
    1. ルート url (https://www.gas.or.jp/jigyosya/) を取得し、
       「一般ガス導管事業者リストを見る」リンク (ichiran/) を辿る。
       リンクが見つからない場合は urljoin(url, "ichiran/") を使う。
    2. 一覧は1ページに全事業者 (ページネーション無し・静的 HTML)。
       ul.content__kekka > li が1事業者。
    3. 供給区域は【都道府県】ごとに区切られているため、
       1レコード = 事業者 × 供給都道府県 として yield する
       (備考指示: 宮城県を含め全都道府県分を取得)。

備考:
    - 都道府県 (Schema.PREF) は「供給区域の都道府県」であり、本社所在地の都道府県ではない。
      本社所在地は EXTRA「本社所在地」に原文のまま格納する。
    - 一覧の「備考」欄は掲載時点で全事業者空。自由記述になり得るため取得しない。
    - 利用規約 (/pdf/common/riyoukiyaku.pdf) は著作物の複製等の一般的な禁止のみで、
      スクレイピング・クローリングの明示的禁止条項は無い。

実行方法:
    python scripts/sites/government/gas.py
    docker compose exec worker python /app/bin/run_flow.py --site-id gas
"""

import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

_RE_PREF_BLOCK = re.compile(r"【([^】]+)】([^【]*)")
_RE_TEL = re.compile(r"\d{2,5}-\d{1,4}-\d{3,4}")
_RE_PREF_HEAD = re.compile(r"^(北海道|東京都|京都府|大阪府|.{2,3}県)")


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


class GasScraper(StaticCrawler):
    """日本ガス協会 一般ガス導管事業者一覧 スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["供給区域(市町村名)", "本社所在地"]

    def parse(self, url: str) -> Generator[dict, None, None]:
        top = self.get_soup(url)
        list_url = None
        if top is not None:
            for a in top.find_all("a", href=True):
                if "ichiran" in a["href"]:
                    list_url = urljoin(url, a["href"])
                    break
        if not list_url:
            list_url = urljoin(url, "ichiran/")

        soup = self.get_soup(list_url)
        if soup is None:
            raise RuntimeError(f"一覧ページを取得できません: {list_url}")

        items = soup.select("ul.content__kekka > li")
        self.total_items = len(items)
        for li in items:
            yield from self._parse_operator(li, list_url)

    def _parse_operator(self, li, page_url: str):
        h4 = li.select_one(".content__kekka__header h4")
        name = _clean(h4.get_text()) if h4 else ""
        if not name:
            return
        head_a = li.select_one(".content__kekka__header a[href]")
        hp = head_a["href"].strip() if head_a else ""

        address, tel, area_text = "", "", ""
        for b in li.select(":scope > ul.content__kekka__body > li"):
            label_el = b.select_one(".content__kekka__body__area")
            if label_el:
                label = _clean(label_el.get_text())
                value_el = b.select_one(".content__kekka__body__list")
                if label == "供給区域" and value_el:
                    area_text = value_el.get_text("", strip=True)
                continue
            a = b.find("a", href=True)
            if a:
                hp = hp or a["href"].strip()
                continue
            text = _clean(b.get_text(" "))
            if not text:
                continue
            if not tel and _RE_TEL.search(text) and not _RE_PREF_HEAD.match(text):
                tel = text
            elif not address:
                address = text

        blocks = [
            (_clean(p), "、".join(x.strip() for x in c.split("、") if x.strip()))
            for p, c in _RE_PREF_BLOCK.findall(area_text)
        ]
        if not blocks:
            m = _RE_PREF_HEAD.match(address)
            blocks = [(m.group(1) if m else "", _clean(area_text))]

        for pref, cities in blocks:
            yield {
                Schema.NAME: name,
                Schema.URL: page_url,
                Schema.PREF: pref,
                Schema.HP: hp,
                Schema.TEL: tel,
                "供給区域(市町村名)": cities,
                "本社所在地": address,
            }


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO)
    scraper = GasScraper()
    scraper.execute("https://www.gas.or.jp/jigyosya/")
    print(f"\n取得件数: {len(scraper.items)}")
