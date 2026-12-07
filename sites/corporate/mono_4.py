"""
イプロスものづくり (mono.ipros.com) — 電設資材系カテゴリ掲載企業スクレイパー (mono_4)

既存 mono.py (全企業検索 /search/company/ 巡回)・ipros.py とは別サイトとして、電設資材系の 12 カテゴリに
掲載されている企業だけを対象にする。備考で例示された電設資材系カテゴリ
(分電盤・ブレーカ・遮断器・コンセント・スイッチ・電線管・ケーブルラック・プルボックス) も追加。

2026-12 時点で一部カテゴリ (cg1/配電盤・cg2/電線ケーブル・分電盤・ブレーカ・遮断器) は
/category/{hash}/index.html の新レイアウトへ 301 リダイレクトされる。旧レイアウト
(ul.category-links--scrollable) と新レイアウト (div.g-company-card__name) の両方に対応する。

取得フロー:
    1. 対象カテゴリページ /cg1|cg2/{カテゴリ名}/ (1ページ目) の
       「メーカー・企業」リスト (旧: ul.category-links--scrollable / 新: div.g-company-card__name)
       から企業IDを収集。
       1ページ目に掲載企業が全件並ぶ (タイトル「…N社」と件数一致を確認済み)。
       複数カテゴリに掲載の企業は1件にまとめ、掲載カテゴリを " / " 区切りで保持する。
    2. 企業詳細 /company/detail/{ID}/ → 会社概要テーブル (企業名/従業員数/連絡先/業種)
       + サマリ (設立/資本金)。名称は「本社」等の拠点表記を含む生値のまま保持
       (後工程で除去する)。
    3. 企業カタログ一覧 /company/detail/{ID}/catalog/?p=N → カタログ名 (h3.catalog-item__name)

robots.txt 配慮:
    /api/ /inquiry/ /whitepaper/ /popup/ /preConversion/ とキーワード検索URL
    (?keyword= / ?cid=) にはアクセスしない。公式サイトURLは
    /preConversion/externalLink/?url=... の href から url パラメータを
    デコードするだけで、リンク先にはアクセスしない。

実行方法:
    python scripts/sites/corporate/mono_4.py
"""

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

# 備考で指定された対象カテゴリ (順序 = 巡回順)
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
    # 備考「cg一覧で電設資材に当たるカテゴリがあれば追加」に基づく追加分
    "cg2/分電盤",
    "cg2/ブレーカ",
    "cg2/遮断器",
    "cg1/コンセント",
    "cg2/スイッチ",
    "cg2/電線管",
    "cg2/ケーブルラック",
    "cg2/プルボックス",
]

# 旧レイアウト / 新レイアウト (/category/{hash}/) の掲載企業名リンク
_COMPANY_ANCHOR_SELECTORS = (
    "ul.category-links--scrollable a.category-links-item__anchor[href*='/company/detail/']",
    "div.g-company-card__name a[href*='/company/detail/']",
)

CATALOG_PER_PAGE = 45
MAX_CATALOG_PAGES = 30  # 1社あたりのカタログ一覧ページ上限 (45件×30=1350件)

_POST_CODE_RE = re.compile(r"〒?\s*(\d{3}-?\d{4})")
_TEL_RE = re.compile(r"TEL[:：]\s*([\d\-()+ 　]+)")
_CATALOG_TAB_RE = re.compile(r"カタログ\s*[（(]\s*([\d,]+)\s*[)）]")
_CATALOG_TOTAL_RE = re.compile(r"全\s*([\d,]+)\s*件")
_COMPANY_ID_RE = re.compile(r"/company/detail/(\d+)/?")

_PREF_PATTERN = re.compile(
    r"^(北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|"
    r"埼玉県|千葉県|東京都|神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|"
    r"岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|大阪府|兵庫県|奈良県|和歌山県|"
    r"鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|福岡県|"
    r"佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)


def _clean(s) -> str:
    if s is None:
        return ""
    return re.sub(r"\s+", " ", str(s).replace("　", " ")).strip()


def _cat_label(path: str) -> str:
    """'cg2/電設資材' -> '電設資材'"""
    return path.split("/", 1)[1]


class MonoIpros4Scraper(StaticCrawler):
    """イプロスものづくり 電設資材系カテゴリ掲載企業スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["掲載カテゴリ", "企業カタログ一覧URL", "カタログ件数", "カタログ名"]

    def _get(self, url: str):
        """負荷配慮のため、全リクエストの前に DELAY 秒待つ。"""
        time.sleep(self.DELAY)
        return self.get_soup(url)

    # ------------------------------------------------------------------
    def parse(self, url: str) -> Generator[dict, None, None]:
        base = url if url.endswith("/") else url + "/"

        # 1. 対象カテゴリの掲載企業を収集 (20 リクエストのみ)
        companies: dict[str, dict] = {}  # id -> {"name": str, "cats": [str]}
        for cat in TARGET_CATEGORIES:
            cat_url = urljoin(base, quote(cat, safe="/") + "/")
            soup = self._get(cat_url)
            if soup is None:
                self.logger.warning("カテゴリ取得失敗: %s", cat_url)
                continue
            anchors = []
            for sel in _COMPANY_ANCHOR_SELECTORS:
                anchors = soup.select(sel)
                if anchors:
                    break
            n_new = 0
            for a in anchors:
                m = _COMPANY_ID_RE.search(a.get("href", ""))
                if not m:
                    continue
                cid = m.group(1)
                label = _clean(a.get_text(" "))
                entry = companies.get(cid)
                if entry is None:
                    companies[cid] = {"name": label, "cats": [_cat_label(cat)]}
                    n_new += 1
                elif _cat_label(cat) not in entry["cats"]:
                    entry["cats"].append(_cat_label(cat))
            self.logger.info("カテゴリ %s: 企業 %d 件 (新規 %d)", cat, len(anchors), n_new)

        self.logger.info("対象企業 合計 %d 社", len(companies))

        # 2. 企業ごとに詳細 + カタログ一覧を取得し即 yield
        yielded = 0
        for cid, entry in companies.items():
            try:
                item = self._scrape_company(base, cid, entry)
            except Exception as e:  # 1社の失敗で全体を止めない
                self.logger.warning("企業取得失敗 (スキップ): %s — %s", cid, e)
                continue
            if item:
                yielded += 1
                yield item

        self.total_items = yielded
        self.logger.info("全件取得完了: %d 件", yielded)

    # ------------------------------------------------------------------
    def _scrape_company(self, base: str, cid: str, entry: dict) -> dict | None:
        detail_url = urljoin(base, f"company/detail/{cid}/")
        catalog_url = urljoin(base, f"company/detail/{cid}/catalog/")

        soup = self._get(detail_url)
        if soup is None:
            return None

        data: dict = {
            Schema.URL: detail_url,
            Schema.NAME: entry["name"],
            Schema.PREF: "",
            Schema.POST_CODE: "",
            Schema.ADDR: "",
            Schema.TEL: "",
            Schema.HP: "",
            Schema.EMP_NUM: "",
            Schema.CAP: "",
            Schema.OPEN_DATE: "",
            Schema.CAT_SITE: "",
            "掲載カテゴリ": " / ".join(entry["cats"]),
            "企業カタログ一覧URL": catalog_url,
            "カタログ件数": "",
            "カタログ名": "",
        }

        # --- 会社概要テーブル ---
        rows: dict[str, str] = {}
        table = soup.select_one("table.company-detail__table")
        if table:
            for tr in table.select("tr"):
                th, td = tr.find("th"), tr.find("td")
                if not th or not td:
                    continue
                key = _clean(th.get_text())
                if key:
                    rows[key] = _clean(td.get_text(" "))

        # --- サマリ (設立 / 資本金 / 従業員数 / 住所 / 電話) ---
        summary: dict[str, str] = {}
        for it in soup.select(".company-summary__description-item"):
            lab = it.select_one(".company-summary__description-label")
            val = it.select_one(".company-summary__description-secondary")
            if lab and val:
                summary[_clean(lab.get_text())] = _clean(val.get_text(" "))

        # 名称は企業詳細の生値 (拠点表記込み) を優先。無ければカテゴリ側ラベル
        data[Schema.NAME] = rows.get("企業名", "") or entry["name"]
        data[Schema.CAT_SITE] = rows.get("業種", "")

        data[Schema.EMP_NUM] = rows.get("従業員数", "") or summary.get("従業員数", "")
        data[Schema.CAP] = summary.get("資本金", "")
        data[Schema.OPEN_DATE] = summary.get("設立", "")

        contact = rows.get("連絡先", "")
        address_line = ""
        if contact:
            pc = _POST_CODE_RE.search(contact)
            if pc:
                data[Schema.POST_CODE] = pc.group(1)
                address_line = contact.replace(pc.group(0), "", 1)
            else:
                address_line = contact
            address_line = re.sub(r"地図で見る.*", "", address_line, flags=re.S)
            address_line = re.sub(r"(TEL|FAX)[:：].*", "", address_line, flags=re.S)
            address_line = _clean(address_line)
            tel_m = _TEL_RE.search(contact)
            if tel_m:
                data[Schema.TEL] = _clean(tel_m.group(1)).replace(" ", "")
        if not address_line:
            address_line = summary.get("住所", "")
        if not data[Schema.TEL]:
            data[Schema.TEL] = summary.get("電話", "")

        pref_m = _PREF_PATTERN.match(address_line)
        if pref_m:
            data[Schema.PREF] = pref_m.group(1)
            data[Schema.ADDR] = _clean(address_line[pref_m.end():])
        else:
            data[Schema.ADDR] = address_line

        # --- 公式サイト (externalLink の url パラメータをデコードするだけ。遷移はしない) ---
        for a in soup.select("a[href*='externalLink']"):
            if "公式サイト" not in a.get_text():
                continue
            qs = parse_qs(urlparse(a.get("href", "")).query)
            if qs.get("url"):
                data[Schema.HP] = qs["url"][0]
                break

        # --- カタログ件数 (詳細ページのタブ「カタログ(N)」) ---
        tab_count = None
        for a in soup.select("a[href$='/catalog/']"):
            m = _CATALOG_TAB_RE.search(a.get_text(" "))
            if m:
                tab_count = int(m.group(1).replace(",", ""))
                break
        if tab_count is not None:
            data["カタログ件数"] = str(tab_count)

        # --- カタログ一覧 (掲載がある場合のみ取得) ---
        if tab_count != 0:
            count, names = self._scrape_catalogs(catalog_url)
            if count is not None:
                data["カタログ件数"] = str(count)
            data["カタログ名"] = " / ".join(names)
        else:
            data["カタログ件数"] = "0"

        return data

    def _scrape_catalogs(self, catalog_url: str) -> tuple[int | None, list[str]]:
        names: list[str] = []
        total: int | None = None
        for page in range(1, MAX_CATALOG_PAGES + 1):
            page_url = catalog_url if page == 1 else f"{catalog_url}?p={page}"
            soup = self._get(page_url)
            if soup is None:
                break
            if total is None:
                m = _CATALOG_TOTAL_RE.search(soup.get_text(" "))
                if m:
                    total = int(m.group(1).replace(",", ""))
            page_names = [
                _clean(h.get_text(" "))
                for h in soup.select(".company-catalog h3.catalog-item__name")
            ]
            page_names = [n for n in page_names if n]
            if not page_names:
                break
            names.extend(page_names)
            if total is not None and len(names) >= total:
                break
            if len(page_names) < CATALOG_PER_PAGE:
                break
        return total, names


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = MonoIpros4Scraper()
    scraper.execute("https://mono.ipros.com/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
