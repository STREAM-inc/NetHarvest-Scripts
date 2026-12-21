"""
イプロスものづくり (mono.ipros.com) — 建材・工具・医療福祉カテゴリ掲載企業スクレイパー (mono_6)

対象 (備考指定):
    - 企業検索 業種 business_class=31 (建材・資材・什器, 約1,820社)  ← 起点 url
    - 企業検索 業種 business_class=44 (医療・福祉, 約63社)
    - 製品検索 category2=131/132/133/134 (切削工具・研磨材・作業工具・電動空圧工具) の掲載企業
      ※ category2 は製品検索 (/search/product/) 側のパラメータ。/search/company/?category2=N は
        フィルタが無視され全企業 (約4.9万社) が返るため使わない。
        /cg2/切削工具/ 等のカテゴリランキングページは別の母集団 (例: 作業工具 22社 vs 製品 9,515件)
        なので使わない。製品検索を ?p=N (45件/ページ) で巡回し、各製品の出展企業IDを集める。

取得フロー:
    1. ソース (企業検索 2 本 → 製品検索 4 本) を順に ?p=N でページ送り。
       ページ内で初出の企業IDごとに即座に 2. へ進み yield する (全件収集→一括 yield はしない)。
    2. 企業ページ /company/detail/{ID}/ → 会社概要テーブル (企業名/従業員数/連絡先/業種)
       + サマリ (設立/資本金/従業員数/住所/電話) + 事業内容 + 公式サイト。
    3. 資料一覧 /company/detail/{ID}/catalog/?p=N (45件/ページ) → 資料の種類が
       「製品カタログ」「総合カタログ」の資料名を「／」区切り・件数に集約。
       資料の閲覧ページ (/popup/...) やダウンロードにはアクセスしない。

掲載カテゴリ:
    企業を初めて検出した時点までに見つかったソースのラベル (例: 建材・資材・什器 / 切削工具)。
    企業は初出時に即 yield するため、後続ソースでのみ重複検出された分は含まれない。

robots.txt 配慮:
    /preConversion/externalLink/ /api/ /bookmark/ /whitepaper/ /popup/、
    keyword= 付き検索、/cg*?cid=、searchCompanyRootId= にはアクセスしない。
    公式サイトURLは externalLink の href の url パラメータをデコードするだけ。

実行方法:
    python scripts/sites/corporate/mono_6.py
"""

import math
import re
import sys
import time
from pathlib import Path
from typing import Generator
from urllib.parse import parse_qs, urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

# 起点 url (business_class=31) に続けて巡回する追加ソース (サイトルート相対)
EXTRA_SOURCES = [
    "/search/company/?business_class=44",
    "/search/product/?category2=131",  # 切削工具
    "/search/product/?category2=132",  # 研磨材
    "/search/product/?category2=133",  # 作業工具
    "/search/product/?category2=134",  # 電動・空圧工具
]

PER_PAGE = 45
MAX_LIST_PAGES = 400  # 1ソースあたりの安全上限 (作業工具 9,515件 ≒ 212ページ)
MAX_CATALOG_PAGES = 30
TARGET_CATALOG_KINDS = ("製品カタログ", "総合カタログ")

_LIST_ANCHOR_SELECTORS = (
    "a.search-result-company-item__name-link[href*='/company/detail/']",
    "a.search-result-product-item__company-name[href*='/company/detail/']",
)

_COMPANY_ID_RE = re.compile(r"/company/detail/(\d+)/?$")
_TOTAL_RE = re.compile(r"全\s*([\d,]+)\s*件")
_POST_CODE_RE = re.compile(r"〒?\s*(\d{3}-?\d{4})")
_TEL_RE = re.compile(r"TEL[:：]\s*([\d\-()+ 　]+)")
_CATALOG_TAB_RE = re.compile(r"カタログ\s*[（(]\s*([\d,]+)\s*[)）]")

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


def _page_url(src: str, page: int) -> str:
    if page == 1:
        return src
    return f"{src}{'&' if '?' in src else '?'}p={page}"


class MonoIpros6Scraper(StaticCrawler):
    """イプロスものづくり 建材・工具・医療福祉カテゴリ掲載企業スクレイパー"""

    DELAY = 1.0  # 過度な負荷をかけないよう全リクエスト前に待機
    EXTRA_COLUMNS = [
        "掲載カテゴリ",
        "企業ページURL",
        "企業カタログ一覧URL",
        "カタログ件数",
        "カタログ名",
    ]

    def _get(self, url: str):
        time.sleep(self.DELAY)
        return self.get_soup(url)

    # ------------------------------------------------------------------
    def parse(self, url: str) -> Generator[dict, None, None]:
        sources = [url] + [urljoin(url, s) for s in EXTRA_SOURCES]
        companies: dict[str, list[str]] = {}  # id -> 掲載カテゴリ
        yielded = 0

        for src in sources:
            label = ""
            total_pages = None
            for page in range(1, MAX_LIST_PAGES + 1):
                if total_pages is not None and page > total_pages:
                    break
                page_url = _page_url(src, page)
                soup = self._get(page_url)
                if soup is None:
                    self.logger.warning("一覧取得失敗: %s", page_url)
                    break
                if page == 1:
                    label = self._source_label(soup)
                    m = _TOTAL_RE.search(soup.get_text(" "))
                    if m:
                        total_pages = math.ceil(int(m.group(1).replace(",", "")) / PER_PAGE)
                    self.logger.info("ソース %s (%s): %s ページ", src, label, total_pages)

                ids = self._list_ids(soup)
                if not ids:
                    break
                for cid in ids:
                    cats = companies.get(cid)
                    if cats is not None:
                        if label and label not in cats:
                            cats.append(label)
                        continue
                    companies[cid] = [label] if label else []
                    try:
                        item = self._scrape_company(url, cid, companies[cid])
                    except Exception as e:  # 1社の失敗で全体を止めない
                        self.logger.warning("企業取得失敗 (スキップ): %s — %s", cid, e)
                        continue
                    if item:
                        yielded += 1
                        yield item

        self.logger.info("全件取得完了: %d 社", yielded)

    # ------------------------------------------------------------------
    @staticmethod
    def _source_label(soup) -> str:
        h1 = soup.find("h1")
        if h1:
            t = _clean(h1.get_text(" "))
            t = re.sub(r"の(企業|製品)一覧$", "", t)
            if t and t != "すべて":
                return t
        title = soup.title.get_text() if soup.title else ""
        return _clean(title.split("|")[0])

    @staticmethod
    def _list_ids(soup) -> list[str]:
        ids: list[str] = []
        for sel in _LIST_ANCHOR_SELECTORS:
            for a in soup.select(sel):
                m = _COMPANY_ID_RE.search(urlparse(a.get("href", "")).path)
                if m and m.group(1) not in ids:
                    ids.append(m.group(1))
        return ids

    # ------------------------------------------------------------------
    def _scrape_company(self, url: str, cid: str, cats: list[str]) -> dict | None:
        detail_url = urljoin(url, f"/company/detail/{cid}/")
        catalog_url = urljoin(url, f"/company/detail/{cid}/catalog/")

        soup = self._get(detail_url)
        if soup is None:
            return None

        data: dict = {
            Schema.URL: detail_url,
            Schema.NAME: "",
            Schema.PREF: "",
            Schema.POST_CODE: "",
            Schema.ADDR: "",
            Schema.TEL: "",
            Schema.HP: "",
            Schema.EMP_NUM: "",
            Schema.CAP: "",
            Schema.OPEN_DATE: "",
            Schema.LOB: "",
            Schema.CAT_SITE: "",
            "掲載カテゴリ": " / ".join(cats),
            "企業ページURL": detail_url,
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
                if th and td:
                    key = _clean(th.get_text())
                    if key:
                        rows[key] = _clean(td.get_text(" "))

        # --- サマリ ---
        summary: dict[str, str] = {}
        for it in soup.select(".company-summary__description-item"):
            lab = it.select_one(".company-summary__description-label")
            val = it.select_one(".company-summary__description-secondary")
            if lab and val:
                summary[_clean(lab.get_text())] = _clean(val.get_text(" "))

        name = rows.get("企業名", "")
        if not name and soup.title:
            name = _clean(soup.title.get_text().split("|")[0])
        data[Schema.NAME] = name
        data[Schema.CAT_SITE] = rows.get("業種", "")
        data[Schema.EMP_NUM] = rows.get("従業員数", "") or summary.get("従業員数", "")
        data[Schema.CAP] = summary.get("資本金", "")
        data[Schema.OPEN_DATE] = summary.get("設立", "")

        # --- 連絡先 (〒 / 住所 / TEL) ---
        contact = rows.get("連絡先", "")
        address_line = ""
        if contact:
            pc = _POST_CODE_RE.search(contact)
            address_line = contact
            if pc:
                data[Schema.POST_CODE] = pc.group(1)
                address_line = contact.replace(pc.group(0), "", 1)
            address_line = re.sub(r"地図で見る.*", "", address_line, flags=re.S)
            address_line = _clean(re.sub(r"(TEL|FAX)[:：].*", "", address_line, flags=re.S))
            tel_m = _TEL_RE.search(contact)
            if tel_m:
                data[Schema.TEL] = _clean(tel_m.group(1)).replace(" ", "")
        if not address_line:
            address_line = summary.get("住所", "")
        if not data[Schema.TEL]:
            data[Schema.TEL] = summary.get("電話", "")
        if not re.search(r"\d", data[Schema.TEL]):  # 「-」のみ等は未登録扱い
            data[Schema.TEL] = ""

        pref_m = _PREF_PATTERN.match(address_line)
        if pref_m:
            data[Schema.PREF] = pref_m.group(1)
            data[Schema.ADDR] = _clean(address_line[pref_m.end():])
        else:
            data[Schema.ADDR] = address_line

        # --- 事業内容 (備考で取得指定) ---
        for sec in soup.select("section.company-info__item"):
            h2 = sec.find("h2")
            if h2 and _clean(h2.get_text()) == "事業内容":
                p = sec.select_one(".company-info__text")
                if p:
                    data[Schema.LOB] = _clean(p.get_text(" "))
                break

        # --- 公式サイト (url パラメータをデコードするだけ。遷移しない) ---
        for a in soup.select("a[href*='externalLink']"):
            if "公式サイト" not in a.get_text():
                continue
            qs = parse_qs(urlparse(a.get("href", "")).query)
            if qs.get("url"):
                data[Schema.HP] = qs["url"][0]
                break

        # --- カタログ (タブ件数 0 なら資料一覧は取得しない) ---
        tab_count = None
        for a in soup.select("a[href$='/catalog/']"):
            m = _CATALOG_TAB_RE.search(a.get_text(" "))
            if m:
                tab_count = int(m.group(1).replace(",", ""))
                break
        names: list[str] = []
        if tab_count != 0:
            names = self._scrape_catalogs(catalog_url)
        data["カタログ件数"] = str(len(names))
        data["カタログ名"] = "／".join(names)
        return data

    def _scrape_catalogs(self, catalog_url: str) -> list[str]:
        names: list[str] = []
        total = None
        seen = 0
        for page in range(1, MAX_CATALOG_PAGES + 1):
            page_url = _page_url(catalog_url, page)
            soup = self._get(page_url)
            if soup is None:
                break
            if total is None:
                m = _TOTAL_RE.search(soup.get_text(" "))
                if m:
                    total = int(m.group(1).replace(",", ""))
            items = soup.select(".company-catalog section.catalog-item") or soup.select(
                "section.catalog-item"
            )
            if not items:
                break
            for it in items:
                seen += 1
                kinds = {_clean(t.get_text(" ")) for t in it.select(".catalog-item__tags .tag")}
                if not kinds.intersection(TARGET_CATALOG_KINDS):
                    continue
                n = it.select_one("h3.catalog-item__name")
                name = _clean(n.get_text(" ")) if n else ""
                if name:
                    names.append(name)
            if (total is not None and seen >= total) or len(items) < PER_PAGE:
                break
        return names


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = MonoIpros6Scraper()
    scraper.execute("https://mono.ipros.com/search/company/?business_class=31")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
