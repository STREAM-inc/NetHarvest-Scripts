"""
doda — 転職求人サイト doda（デューダ）スクレイパー

取得対象:
    - doda 全求人一覧 (JobSearchList.action) → 各求人詳細 (-tab__jd/) の会社概要と募集要項

取得フロー:
    [A] 本番サイトに届く場合 (live)
        1. 引数 url の一覧ページ (?page=N) を巡回し、article 単位で求人カードを検出
        2. 各求人の詳細ページ (-tab__jd/) を取得
    [B] 本番サイトが Akamai に遮断される場合 (Common Crawl フォールバック)
        doda.jp は AWS 系 egress から全パスで HTTP/2 INTERNAL_ERROR (Akamai の IP 遮断)
        になり、requests / Playwright のどちらでも取得できない (2026-12 実測)。
        その場合は Common Crawl のインデックスから求人詳細ページを列挙し、
        WARC を Range 取得して同じパーサで解析する (カバー範囲は CC のクロール分のみ)。
    共通: 企業名 (h1) と会社概要 DL（事業概要/所在地/代表者/従業員数/資本金/設立/企業URL 等）、
          募集要項セクション（仕事内容/勤務地/勤務時間/雇用形態/給与/待遇/休日 等）を抽出

実行方法:
    python scripts/sites/jobs/doda.py
    python bin/run_flow.py --site-id doda
"""

import gzip
import json
import re
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Generator

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

import requests
from bs4 import BeautifulSoup

from src.framework.static import StaticCrawler
from src.const.schema import Schema


JID_PATTERN = re.compile(r"j_jid__(\d+)")
LIVE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ja,en-US;q=0.8,en;q=0.6",
}

PREF_PATTERN = re.compile(
    r"^(北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|"
    r"茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|神奈川県|"
    r"新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|"
    r"静岡県|愛知県|三重県|滋賀県|京都府|大阪府|兵庫県|"
    r"奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|"
    r"徳島県|香川県|愛媛県|高知県|福岡県|佐賀県|長崎県|"
    r"熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)

POSTAL_PATTERN = re.compile(r"〒?\s*(\d{3}-?\d{4})")

# 「代表取締役社長 山田 太郎」→ 役職 + 氏名 に分離
REP_PATTERN = re.compile(
    r"^\s*(代表取締役社長CEO|代表取締役会長|代表取締役社長|代表取締役|"
    r"代表執行役員社長|代表執行役|代表役員|取締役社長|会長兼社長|"
    r"社長|会長|代表者|代表|CEO)\s+(.+?)\s*$"
)

EMPLOYMENT_TAGS = {
    "正社員", "契約社員", "業務委託", "派遣社員", "紹介予定派遣",
    "アルバイト・パート", "アルバイト", "パート",
}


def _clean(s) -> str:
    if s is None:
        return ""
    return re.sub(r"\s+", " ", str(s)).strip()


class DodaScraper(StaticCrawler):
    """doda（デューダ）求人スクレイパー"""

    DELAY = 1.0
    TIMEOUT = 30
    # 本番サイトの疎通確認は短いタイムアウト・リトライ無しで行う
    # (Akamai 遮断時は HTTP/2 エラー or 無応答になり、既定リトライだと数分待たされる)
    LIVE_PROBE_TIMEOUT = (5, 10)

    # ---- Common Crawl フォールバックの設定 ----
    CC_FALLBACK = True
    CC_COLLINFO_URL = "https://index.commoncrawl.org/collinfo.json"
    CC_INDEX_URL = "https://index.commoncrawl.org/{collection}-index"
    CC_DATA_URL = "https://data.commoncrawl.org/{filename}"
    CC_MAX_COLLECTIONS = 12
    CC_INDEX_LIMIT = 5000

    EXTRA_COLUMNS = [
        "求人ID",
        "求人タイトル",
        "雇用形態",
        "勤務地",
        "勤務時間",
        "給与",
        "仕事内容",
        "対象となる方",
        "待遇・福利厚生",
        "休日・休暇",
        "売上高",
        "平均年齢",
        "取得ソース",
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        seen_ids: set[str] = set()

        first = self._get_live(self._page_url(url, 1))
        if first is not None and first.select('a[href*="JobSearchDetail/j_jid"]'):
            self.logger.info("本番サイトから取得します: %s", url)
            yield from self._crawl_live(url, first, seen_ids)
            return

        if not self.CC_FALLBACK:
            self.logger.error("本番サイトに到達できず、Common Crawl フォールバックも無効です")
            return
        self.logger.warning(
            "本番サイトに到達できません (Akamai による実行元 IP の遮断)。"
            "Common Crawl のアーカイブから取得します。"
        )
        yield from self._crawl_common_crawl(url, seen_ids)

    # ---------------------------------------------------------- #
    #  [A] 本番サイト                                             #
    # ---------------------------------------------------------- #
    @staticmethod
    def _page_url(url: str, page: int) -> str:
        parts = urllib.parse.urlsplit(url)
        query = dict(urllib.parse.parse_qsl(parts.query))
        query["page"] = str(page)
        return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))

    def _get_live(self, url: str) -> BeautifulSoup | None:
        """本番サイトを取得する。遮断済みと判定したら以降は通信しない。"""
        if getattr(self, "_live_blocked", False):
            return None
        try:
            res = requests.get(url, headers=LIVE_HEADERS, timeout=self.LIVE_PROBE_TIMEOUT)
        except requests.RequestException as exc:
            self._live_blocked = True
            self.logger.warning("本番サイト取得エラー %s: %s", url, exc)
            return None
        if res.status_code != 200:
            self.logger.warning("本番サイト応答 %s: %s", res.status_code, url)
            if res.status_code in (403, 429):
                self._live_blocked = True
            return None
        return BeautifulSoup(res.text, "html.parser")

    def _crawl_live(
        self, url: str, first: BeautifulSoup, seen_ids: set[str]
    ) -> Generator[dict, None, None]:
        total_pages = self._detect_total_pages(first)
        if total_pages:
            self.total_items = total_pages * 50
            self.logger.info(
                "doda 総ページ数: %d / 推定求人件数: 約 %d 件", total_pages, self.total_items
            )
        max_page = total_pages or 10000

        page = 1
        consecutive_empty = 0

        while page <= max_page and consecutive_empty < 5:
            if page == 1:
                soup = first
            else:
                time.sleep(self.DELAY)
                soup = self._get_live(self._page_url(url, page))
            if soup is None:
                consecutive_empty += 1
                page += 1
                continue

            articles = soup.select("article")
            if not articles:
                consecutive_empty += 1
                page += 1
                continue
            consecutive_empty = 0

            for art in articles:
                yield from self._process_article(art, seen_ids, url)

            page += 1

    def _detect_total_pages(self, soup: BeautifulSoup) -> int | None:
        max_p = 0
        for a in soup.select('a[href*="JobSearchList.action"]'):
            m = re.search(r"page=(\d+)", a.get("href", ""))
            if m:
                max_p = max(max_p, int(m.group(1)))
        return max_p or None

    def _process_article(
        self, article, seen_ids: set[str], base_url: str
    ) -> Generator[dict, None, None]:
        link = article.select_one('a[href*="JobSearchDetail/j_jid"]')
        if not link:
            return
        href = link.get("href", "")
        m = re.search(r"j_jid__(\d+)", href)
        if not m:
            return
        job_id = m.group(1)
        if job_id in seen_ids:
            return
        seen_ids.add(job_id)

        detail_url = self._detail_url(base_url, job_id)

        # 一覧ページのメタデータ（詳細が取れなかったときのフォールバック）
        list_info: dict[str, str] = {"求人ID": job_id}
        name_h2 = article.select_one(".jobCard-header__link h2")
        list_info["_list_name"] = _clean(name_h2.get_text()) if name_h2 else ""
        title_p = article.select_one(".jobCard-header__link p")
        list_info["求人タイトル"] = _clean(title_p.get_text()) if title_p else ""

        # タグから雇用形態を抽出
        tags = [_clean(t.get_text()) for t in article.select(".jobCard-tag")]
        list_info["_employment_list"] = next((t for t in tags if t in EMPLOYMENT_TAGS), "")

        # 一覧の infoList から参考データを拾う（詳細が無い場合のフォールバック）
        for dl in article.select("ul.jobCard-infoList > li dl.jobCard-info"):
            title_el = dl.select_one(".jobCard-info__title")
            content_el = dl.select_one(".jobCard-info__content")
            if not title_el or not content_el:
                continue
            t = _clean(title_el.get_text())
            c = _clean(content_el.get_text())
            if t == "勤務地":
                list_info["_勤務地_list"] = c
            elif t == "給与":
                list_info["_給与_list"] = c
            elif t == "事業":
                list_info["_事業_list"] = c
            elif t == "仕事":
                list_info["_仕事_list"] = c
            elif t == "対象":
                list_info["_対象_list"] = c

        time.sleep(self.DELAY)
        soup = self._get_live(detail_url)
        if soup is None:
            return
        item = self._parse_detail(soup, detail_url, list_info, "live")
        if item:
            yield item

    @staticmethod
    def _detail_url(base_url: str, job_id: str) -> str:
        return urllib.parse.urljoin(
            base_url, f"/DodaFront/View/JobSearchDetail/j_jid__{job_id}/-tab__jd/"
        )

    # ---------------------------------------------------------- #
    #  [B] Common Crawl フォールバック                             #
    # ---------------------------------------------------------- #
    def _crawl_common_crawl(
        self, base_url: str, seen_ids: set[str]
    ) -> Generator[dict, None, None]:
        host = urllib.parse.urlsplit(base_url).netloc
        for collection in self._cc_collections():
            for job_id, record in self._cc_job_records(collection, host, seen_ids):
                html = self._cc_fetch_html(record)
                if not html:
                    continue
                item = self._parse_detail(
                    BeautifulSoup(html, "html.parser"),
                    self._detail_url(base_url, job_id),
                    {"求人ID": job_id},
                    f"commoncrawl:{collection}",
                )
                if item:
                    yield item

    def _cc_collections(self) -> list[str]:
        text = self._cc_get_text(self.CC_COLLINFO_URL)
        try:
            data = json.loads(text) if text else []
        except ValueError:
            data = []
        ids = [c["id"] for c in data if isinstance(c, dict) and c.get("id")]
        if not ids:
            self.logger.error("Common Crawl のクロール一覧を取得できませんでした")
        return ids[: self.CC_MAX_COLLECTIONS]

    def _cc_job_records(
        self, collection: str, host: str, seen_ids: set[str]
    ) -> list[tuple[str, dict]]:
        """1 クロール分の求人詳細レコードを job_id ごとに 1 件 (-tab__jd/ 優先) 返す。"""
        params = {
            "url": f"{host}/DodaFront/View/JobSearchDetail/*",
            "output": "json",
            "filter": "status:200",
            "limit": str(self.CC_INDEX_LIMIT),
        }
        index_url = self.CC_INDEX_URL.format(collection=collection)
        text = self._cc_get_text(f"{index_url}?{urllib.parse.urlencode(params)}")

        # 優先度: -tab__jd/ (募集要項) > タブ指定なし > その他タブは使わない
        best: dict[str, tuple[int, dict]] = {}
        for line in (text or "").splitlines():
            if not line.startswith("{"):
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            path = urllib.parse.urlsplit(rec.get("url", "")).path
            m = JID_PATTERN.search(path)
            if not m or not rec.get("filename"):
                continue
            if "-tab__jd" in path:
                rank = 0
            elif "-tab__" not in path:
                rank = 1
            else:
                continue
            job_id = m.group(1)
            if job_id in seen_ids:
                continue
            if job_id not in best or rank < best[job_id][0]:
                best[job_id] = (rank, rec)

        seen_ids.update(best)
        self.logger.info("%s: 求人詳細 %d 件", collection, len(best))
        return [(jid, rec) for jid, (_, rec) in best.items()]

    def _cc_fetch_html(self, record: dict) -> str:
        """WARC の該当レコードだけを Range 取得して HTML を返す。"""
        try:
            offset = int(record["offset"])
            length = int(record["length"])
        except (KeyError, TypeError, ValueError):
            return ""
        url = self.CC_DATA_URL.format(filename=record["filename"])
        # Accept-Encoding: identity 必須 (gzip 許可だと S3 が SlowDown 503 を返す)
        headers = {
            "Range": f"bytes={offset}-{offset + length - 1}",
            "Accept-Encoding": "identity",
        }
        for attempt in range(3):
            try:
                res = requests.get(url, headers=headers, timeout=self.TIMEOUT)
                if res.status_code in (200, 206) and res.content[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(res.content)
                    break
                self.logger.info(
                    "WARC 取得リトライ (%s): %s", res.status_code, record.get("url")
                )
            except Exception as exc:  # 通信エラー / gzip 破損
                self.logger.info("WARC 取得エラー %s: %s", record.get("url"), exc)
            time.sleep(1.0 + attempt * 2)
        else:
            self.error_count += 1
            return ""

        parts = raw.split(b"\r\n\r\n", 2)
        if len(parts) < 3:
            return ""
        m = re.search(rb"charset=([\w-]+)", parts[1], re.I)
        charset = m.group(1).decode("ascii", "ignore") if m else "utf-8"
        try:
            return parts[2].decode(charset, "replace")
        except LookupError:
            return parts[2].decode("utf-8", "replace")

    def _cc_get_text(self, url: str) -> str:
        # CC インデックスは混雑時に 502/503/504 を返すので数回リトライする
        for attempt in range(3):
            try:
                res = requests.get(url, timeout=(10, 60))
                if res.status_code == 200:
                    return res.text
                if res.status_code == 404:  # 該当クロールに 1 件も無い
                    return ""
                self.logger.info("Common Crawl インデックス応答 %s: %s", res.status_code, url)
            except requests.RequestException as exc:
                self.logger.info("Common Crawl インデックス取得エラー %s: %s", url, exc)
            time.sleep(2.0 + attempt * 3)
        return ""

    # ---------------------------------------------------------- #
    #  求人詳細ページのパース (live / Common Crawl 共通)           #
    # ---------------------------------------------------------- #
    @staticmethod
    def _jsonld_title(soup: BeautifulSoup) -> str:
        for sc in soup.select('script[type="application/ld+json"]'):
            try:
                obj = json.loads(sc.string or "")
            except ValueError:
                continue
            if isinstance(obj, dict) and obj.get("@type") == "JobPosting":
                return _clean(obj.get("title"))
        return ""

    def _parse_detail(
        self, soup: BeautifulSoup, url: str, list_info: dict[str, str], source: str
    ) -> dict | None:
        data: dict = {Schema.URL: url}
        data["求人ID"] = list_info.get("求人ID", "")
        data["求人タイトル"] = list_info.get("求人タイトル", "") or self._jsonld_title(soup)
        data["取得ソース"] = source

        # 企業名: 詳細ページ h1 を優先（NEW/締切間近などの付随表示が混ざらない）
        h1 = soup.select_one(
            "h1.jobSearchDetail-heading__title, h1[class*='jobSearchDetail-heading__title']"
        )
        if h1:
            data[Schema.NAME] = _clean(h1.get_text())
        elif list_info.get("_list_name"):
            data[Schema.NAME] = list_info["_list_name"]

        # 募集要項セクション（div.jobSearchDetail-sectionItem 内の h2/h3 見出しで判定）
        section_labels = {
            "仕事内容", "対象となる方", "勤務地", "勤務時間",
            "雇用形態", "給与", "待遇・福利厚生", "休日・休暇",
        }
        found_sections: dict[str, str] = {}
        for section in soup.select(".jobSearchDetail-sectionItem"):
            title_el = section.select_one("h3, h2")
            if not title_el:
                continue
            title = _clean(title_el.get_text())
            if title not in section_labels:
                continue
            body_text = _clean(section.get_text(" "))
            if body_text.startswith(title):
                body_text = body_text[len(title):].strip()
            found_sections[title] = body_text

        for col in (
            "仕事内容", "対象となる方", "勤務地", "勤務時間",
            "給与", "待遇・福利厚生", "休日・休暇",
        ):
            data[col] = found_sections.get(col, "")

        # 雇用形態: 詳細セクション → 一覧タグの順でフォールバック
        data["雇用形態"] = (
            found_sections.get("雇用形態", "")
            or list_info.get("_employment_list", "")
        )

        # 会社概要 DL（DescriptionList-module_...）
        company_info: dict[str, str] = {}
        for dl in soup.select('dl[class*="DescriptionList"]'):
            dts = dl.find_all("dt")
            dds = dl.find_all("dd")
            for i, dt in enumerate(dts):
                if i >= len(dds):
                    break
                key = _clean(dt.get_text())
                val = _clean(dds[i].get_text(" "))
                if key:
                    company_info[key] = val

        # 事業内容 (LOB)
        data[Schema.LOB] = (
            company_info.get("事業概要", "")
            or company_info.get("事業内容", "")
            or list_info.get("_事業_list", "")
        )

        # 所在地 → 郵便番号 / 都道府県 / 住所
        address = company_info.get("所在地", "")
        post_code = ""
        pref = ""
        rest = ""
        if address:
            pm = POSTAL_PATTERN.search(address)
            if pm:
                post_code = pm.group(1)
                address = POSTAL_PATTERN.sub("", address, count=1).strip()
            prm = PREF_PATTERN.match(address)
            if prm:
                pref = prm.group(1)
                rest = address[prm.end():].strip()
            else:
                rest = address
        data[Schema.POST_CODE] = post_code
        data[Schema.PREF] = pref
        data[Schema.ADDR] = rest

        # 代表者 → 役職 + 氏名 に分離
        rep = company_info.get("代表者", "")
        pos_nm = ""
        rep_nm = ""
        if rep:
            rm = REP_PATTERN.match(rep)
            if rm:
                pos_nm = rm.group(1)
                rep_nm = _clean(rm.group(2))
            else:
                rep_nm = rep
        data[Schema.POS_NM] = pos_nm
        data[Schema.REP_NM] = rep_nm

        data[Schema.EMP_NUM] = company_info.get("従業員数", "")
        data[Schema.CAP] = company_info.get("資本金", "")
        data[Schema.OPEN_DATE] = company_info.get("設立", "")
        data[Schema.HP] = company_info.get("企業URL", "")

        # EXTRA: 売上高 / 平均年齢 (任意、無ければ空)
        data["売上高"] = company_info.get("売上高", "")
        data["平均年齢"] = company_info.get("平均年齢", "")

        # サイト定義業種（doda は求人カテゴリが検索 URL 側に持たれるため空）
        data[Schema.CAT_SITE] = ""

        if not data.get(Schema.NAME):
            return None
        return data


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = DodaScraper()
    scraper.execute("https://doda.jp/DodaFront/View/JobSearchList.action")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
