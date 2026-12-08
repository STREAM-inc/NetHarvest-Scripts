"""
イプロス (mono.ipros.com) — 企業ごとの資料(カタログ)一覧スクレイパー (mono_5)

対象: 電設資材系カテゴリ (mono_4 と同じ 20 カテゴリ) の掲載企業の
「企業カタログ一覧」 /company/detail/{企業ID}/catalog/ (?p=N で 45 件/ページ)。
1 資料 = 1 行で出力する。

取得フロー:
    1. 起点 url (https://mono.ipros.com/company/detail/) からサイトルートを導出し、
       対象カテゴリページ /cg1|cg2/{カテゴリ名}/ (1ページ目) の掲載企業リンク
       (旧: ul.category-links--scrollable / 新: div.g-company-card__name) から企業IDを収集。
       環境変数 MONO5_COMPANY_URLS_FILE に企業カタログ一覧URL (1行1URL) のファイルを
       指定した場合は、カテゴリ巡回の代わりにそのファイルの企業IDを使う。
    2. 企業ごとに /company/detail/{ID}/catalog/?p=N を巡回し、section.catalog-item から
       資料名 (h3.catalog-item__name) / 資料の種類 (.catalog-item__tags span.tag) /
       資料の詳細URL (電子ブック閲覧リンク、無ければダウンロードリンク) を取得。

資料の詳細ページは存在しない (/catalog/detail/{id}/ は 404)。各資料の閲覧先は
/popup/download/fullbrowse/?catalogId=... で robots.txt Disallow (/popup/) のため、
URL を組み立てて記録するだけでアクセスしない。/whitepaper/ /inquiry/ /api/ も取得しない。

実行方法:
    python scripts/sites/corporate/mono_5.py
"""

import os
import re
import sys
import time
from pathlib import Path
from typing import Generator
from urllib.parse import parse_qs, quote, urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

# 電設資材系カテゴリ (mono_4 と同一。順序 = 巡回順)
TARGET_CATEGORIES = [
    "cg2/電設資材",
    "cg1/配線器具",
    "cg1/配電盤",
    "cg2/電線ケーブル",
    "cg2/絶縁電線",
    "cg2/被覆電線",
    "cg2/耐熱電線",
    "cg2/配線ダクト",
    "cg2/LED照明",
    "cg2/工場照明",
    "cg2/受変電設備",
    "cg1/変電設備",
    "cg2/分電盤",
    "cg2/ブレーカ",
    "cg2/遮断器",
    "cg1/コンセント",
    "cg2/スイッチ",
    "cg2/電線管",
    "cg2/ケーブルラック",
    "cg2/プルボックス",
]

_COMPANY_ANCHOR_SELECTORS = (
    "ul.category-links--scrollable a.category-links-item__anchor[href*='/company/detail/']",
    "div.g-company-card__name a[href*='/company/detail/']",
)

CATALOG_PER_PAGE = 45
MAX_CATALOG_PAGES = 40  # 1社あたりの上限 (45件×40=1800件)

_COMPANY_ID_RE = re.compile(r"/company/detail/(\d+)/?")
_CATALOG_TOTAL_RE = re.compile(r"全\s*([\d,]+)\s*件")


def _clean(s) -> str:
    if s is None:
        return ""
    return re.sub(r"\s+", " ", str(s).replace("　", " ")).strip()


class MonoIpros5Scraper(StaticCrawler):
    """イプロス 企業ごとの資料一覧スクレイパー"""

    DELAY = 1.5  # 過度な負荷をかけないよう全リクエスト前に待機
    EXTRA_COLUMNS = [
        "企業ページURL",
        "企業カタログ一覧URL",
        "資料名",
        "資料の種類",
        "資料の詳細URL",
        "カタログID",
    ]

    def _get(self, url: str):
        time.sleep(self.DELAY)
        return self.get_soup(url)

    # ------------------------------------------------------------------
    def parse(self, url: str) -> Generator[dict, None, None]:
        site_root = urljoin(url, "/")

        companies = self._companies_from_file()
        if companies is None:
            companies = {}
            yielded_any = False
            # カテゴリ 1 つ分の企業を集めたら即座にカタログ巡回へ進む (最初の 1 件を早く yield)
            for cat in TARGET_CATEGORIES:
                new_ids = self._collect_category(site_root, cat, companies)
                for cid in new_ids:
                    for item in self._scrape_catalogs(url, cid, companies[cid]):
                        yielded_any = True
                        yield item
            if not yielded_any:
                self.logger.warning("資料を1件も取得できませんでした")
            return

        for cid, entry in companies.items():
            yield from self._scrape_catalogs(url, cid, entry)

    # ------------------------------------------------------------------
    def _companies_from_file(self) -> dict | None:
        path = os.environ.get("MONO5_COMPANY_URLS_FILE")
        if not path:
            return None
        companies: dict[str, dict] = {}
        with open(path, encoding="utf-8") as f:
            for line in f:
                m = _COMPANY_ID_RE.search(line)
                if m and m.group(1) not in companies:
                    companies[m.group(1)] = {"name": "", "cats": []}
        self.logger.info("入力ファイルから企業 %d 社", len(companies))
        return companies

    def _collect_category(self, site_root: str, cat: str, companies: dict) -> list[str]:
        cat_url = urljoin(site_root, quote(cat, safe="/") + "/")
        soup = self._get(cat_url)
        if soup is None:
            self.logger.warning("カテゴリ取得失敗: %s", cat_url)
            return []
        anchors = []
        for sel in _COMPANY_ANCHOR_SELECTORS:
            anchors = soup.select(sel)
            if anchors:
                break
        label = cat.split("/", 1)[1]
        new_ids: list[str] = []
        for a in anchors:
            m = _COMPANY_ID_RE.search(a.get("href", ""))
            if not m:
                continue
            cid = m.group(1)
            entry = companies.get(cid)
            if entry is None:
                companies[cid] = {"name": _clean(a.get_text(" ")), "cats": [label]}
                new_ids.append(cid)
            elif label not in entry["cats"]:
                entry["cats"].append(label)
        self.logger.info("カテゴリ %s: 企業 %d 件 (新規 %d)", cat, len(anchors), len(new_ids))
        return new_ids

    # ------------------------------------------------------------------
    def _scrape_catalogs(self, url: str, cid: str, entry: dict) -> Generator[dict, None, None]:
        company_url = urljoin(url, f"{cid}/")
        catalog_url = urljoin(url, f"{cid}/catalog/")
        total: int | None = None
        seen = 0
        for page in range(1, MAX_CATALOG_PAGES + 1):
            page_url = catalog_url if page == 1 else f"{catalog_url}?p={page}"
            try:
                soup = self._get(page_url)
            except Exception as e:  # 1社の失敗で全体を止めない
                self.logger.warning("カタログ一覧取得失敗: %s — %s", page_url, e)
                return
            if soup is None:
                return
            if total is None:
                m = _CATALOG_TOTAL_RE.search(soup.get_text(" "))
                if m:
                    total = int(m.group(1).replace(",", ""))
            if not entry.get("name"):
                h1 = soup.select_one("h1")
                if h1:
                    entry["name"] = re.sub(r"の資料ダウンロード$", "", _clean(h1.get_text(" ")))

            items = soup.select(".company-catalog section.catalog-item") or soup.select(
                "section.catalog-item"
            )
            if not items:
                return
            for it in items:
                row = self._parse_item(it, url, company_url, catalog_url, entry)
                if row:
                    seen += 1
                    yield row
            if total is not None and seen >= total:
                return
            if len(items) < CATALOG_PER_PAGE:
                return

    def _parse_item(self, it, url, company_url, catalog_url, entry) -> dict | None:
        name_el = it.select_one("h3.catalog-item__name")
        name = _clean(name_el.get_text(" ")) if name_el else ""
        if not name:
            return None
        kinds = [_clean(t.get_text(" ")) for t in it.select(".catalog-item__tags .tag")]
        kinds = [k for k in kinds if k]

        detail_href = ""
        for sel in ("a[href*='/download/fullbrowse/']", "a[href*='/download/catalog/']"):
            a = it.select_one(sel)
            if a and a.get("href"):
                detail_href = urljoin(url, a["href"])  # URL を記録するだけ (アクセスしない)
                break
        catalog_id = ""
        if detail_href:
            catalog_id = (parse_qs(urlparse(detail_href).query).get("catalogId") or [""])[0]

        return {
            Schema.URL: catalog_url,
            Schema.NAME: entry.get("name", ""),
            "企業ページURL": company_url,
            "企業カタログ一覧URL": catalog_url,
            "資料名": name,
            "資料の種類": " / ".join(kinds),
            "資料の詳細URL": detail_href,
            "カタログID": catalog_id,
        }


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = MonoIpros5Scraper()
    scraper.execute("https://mono.ipros.com/company/detail/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
