"""
マイナビ転職 カスタマーサクセス キーワード検索 — 求人掲載企業情報スクレイパー

取得対象:
    マイナビ転職 (tenshoku.mynavi.jp) のキーワード検索結果に掲載されている求人と、
    求人を出している企業の会社情報。全国対象。
    キーワード: 「カスタマーサクセス」(起点 URL)・「CSスタッフ」「オンボーディング」「導入支援」

取得フロー:
    1. 起点 URL (/list/kw{キーワード}/) の kw セグメントを差し替えて、4 キーワード分の
       検索結果一覧 URL を組み立てる (起点 URL から派生させ、別ルートはハードコードしない)。
    2. 各一覧 (50件/ページ) の div.cassetteRecruit から a[href*=jobinfo-] を取り出し、
       求人ID (jobinfo-{ID}/) で重複除外して詳細ページを取得、1件ごとに即 yield する。
       ページ送りは <link rel="next"> (/list/kw{キーワード}/pg{N}/) を辿る。
    3. 詳細ページの table.jobOfferTable.thL (会社情報) から設立・代表者・従業員数・資本金・
       売上高・事業内容・本社所在地・企業ホームページを、table.jobOfferTable (募集要項) から
       勤務地を、h1 span.occName から求人タイトルを、.jobPointArea__wrap-jobDescription から
       仕事内容 (要約 + 具体的には) を取得する。
       郵便番号は本社所在地に記載が無いため、「問い合わせ」欄の住所が本社所在地と一致する
       場合のみ、その〒を採用する。

    ※ 仕事内容・勤務地は依頼者の備考で取得カラムとして明示指定されているため取得する。
      それ以外の長文自由記述 (給与・福利厚生・応募方法 等) は著作権リスクのため取得しない。
    ※ リクエスト間隔は備考指定により 2 秒以上 (REQUEST_INTERVAL)。
    ※ 利用規約 (https://tenshoku.mynavi.jp/rules/member/) にスクレイピングの明示的禁止条項は無い。

実行方法:
    # ローカルテスト
    python scripts/sites/jobs/tenshoku_5.py

    # Prefect Flow 経由
    python bin/run_flow.py --site-id tenshoku_5
"""

import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

import bs4

from src.framework.static import StaticCrawler
from src.const.schema import Schema

# 起点 URL のキーワードに加えて巡回する追加キーワード (備考指定)
KEYWORDS = ["カスタマーサクセス", "CSスタッフ", "オンボーディング", "導入支援"]

_KW_SEGMENT = re.compile(r"/list/kw[^/]+/")
_JOB_ID = re.compile(r"jobinfo-([\d-]+)")
_POSTAL = re.compile(r"〒\s*(\d{3})-?(\d{4})")

_PREF_PATTERN = re.compile(
    r"(北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|"
    r"埼玉県|千葉県|東京都|神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|"
    r"岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|大阪府|兵庫県|奈良県|和歌山県|"
    r"鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|福岡県|"
    r"佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)


def _clean(s) -> str:
    if s is None:
        return ""
    return re.sub(r"\s+", " ", str(s)).strip()


def _text(el) -> str:
    """要素内テキストを <br> 等の区切りを空白にして整形する。"""
    if el is None:
        return ""
    return _clean(" ".join(el.stripped_strings))


def _nospace(s: str) -> str:
    return re.sub(r"\s+", "", s or "")


class Tenshoku5Scraper(StaticCrawler):
    """マイナビ転職 キーワード検索 (カスタマーサクセス系) 求人企業情報スクレイパー"""

    # 備考指定: リクエスト間隔 2 秒以上。待機は取得側 (REQUEST_INTERVAL) に寄せる
    DELAY = 0.0
    ITEM_DELAY = 0.0
    REQUEST_INTERVAL = 2.0

    EXTRA_COLUMNS = [
        "売上高",
        "求人タイトル",
        "仕事内容",
        "勤務地",
        "検索キーワード",
    ]

    MAX_PAGES_PER_KEYWORD = 200  # 安全弁 (50件/ページ × 200 = 1万件)

    def _setup(self):
        super()._setup()
        self.session.headers.update({
            "Accept": (
                "text/html,application/xhtml+xml,application/xml;q=0.9,"
                "image/avif,image/webp,*/*;q=0.8"
            ),
            "Accept-Language": "ja,en-US;q=0.9,en;q=0.8",
        })

    # ------------------------------------------------------------------ 一覧
    def _keyword_urls(self, url: str) -> list[tuple[str, str]]:
        """起点 URL から各キーワードの一覧 URL を派生させる。起点 URL を先頭にする。"""
        m = _KW_SEGMENT.search(unquote(url))
        base = unquote(url)
        start_kw = unquote(m.group(0)[len("/list/kw"):-1]) if m else ""
        result = [(start_kw, url)]
        if not m:
            return result
        for kw in KEYWORDS:
            if kw == start_kw:
                continue
            result.append((kw, base[:m.start()] + f"/list/kw{kw}/" + base[m.end():]))
        return result

    @staticmethod
    def _normalize(href: str, base: str) -> str:
        full = urljoin(base, href)
        parts = urlsplit(full)
        return urlunsplit((parts.scheme or "https", parts.netloc, parts.path, "", ""))

    def parse(self, url: str) -> Generator[dict, None, None]:
        seen: set[str] = set()
        totals = 0
        for kw, list_url in self._keyword_urls(url):
            page = 0
            next_url: str | None = list_url
            while next_url and page < self.MAX_PAGES_PER_KEYWORD:
                page += 1
                soup = self.get_soup(next_url)
                if soup is None:
                    self.logger.warning("一覧取得失敗: %s", next_url)
                    break
                if page == 1:
                    cnt = soup.select_one(".result__num")
                    m = re.search(r"([\d,]+)", cnt.get_text()) if cnt else None
                    if m:
                        n = int(m.group(1).replace(",", ""))
                        totals += n
                        self.total_items = totals
                        self.logger.info("キーワード「%s」: %d件", kw, n)
                        if n == 0:
                            break

                cards = soup.select("div.cassetteRecruit, div.cassetteRecruitRecommend")
                if not cards:
                    break
                for card in cards:
                    a = card.select_one("a[href*='jobinfo-']")
                    if not a:
                        continue
                    detail_url = self._normalize(a.get("href", ""), next_url)
                    jm = _JOB_ID.search(detail_url)
                    job_id = jm.group(1) if jm else detail_url
                    if job_id in seen:
                        continue
                    seen.add(job_id)
                    try:
                        item = self._scrape_detail(detail_url)
                    except Exception as e:  # noqa: BLE001 — 1件の失敗で全体を止めない
                        self.logger.warning("詳細取得失敗: %s / %s", detail_url, e)
                        continue
                    if item:
                        item["検索キーワード"] = kw
                        yield item

                nxt = soup.select_one("link[rel=next]")
                next_url = self._normalize(nxt["href"], next_url) if nxt and nxt.get("href") else None

    # ------------------------------------------------------------------ 詳細
    def _scrape_detail(self, url: str) -> dict | None:
        soup = self.get_soup(url)
        if soup is None:
            return None

        data: dict = {Schema.URL: url}

        cn = soup.select_one("h1 .companyName") or soup.select_one(".companyName")
        if cn:
            data[Schema.NAME] = _clean(cn.get_text())
        occ = soup.select_one("h1 .occName")
        data["求人タイトル"] = _clean(occ.get_text()) if occ else ""

        # 仕事内容 (要約 + 「具体的には」本文)
        job_desc = ""
        wrap = soup.select_one(".jobPointArea__wrap-jobDescription")
        if wrap:
            parts = []
            head = wrap.select_one(".jobPointArea__head")
            if head:
                parts.append(_text(head))
            for h3 in wrap.select("h3"):
                if "具体的には" in h3.get_text():
                    body = h3.find_next_sibling("div", class_="jobPointArea__body")
                    if body:
                        parts.append(_text(body))
                    break
            job_desc = " ".join(p for p in parts if p)
        data["仕事内容"] = job_desc

        # 募集要項テーブル (thL ではない最初の jobOfferTable)
        data["勤務地"] = ""
        for tbl in soup.select("table.jobOfferTable"):
            classes = tbl.get("class", [])
            if "thL" in classes or "jobOfferTable-howToApply" in classes:
                continue
            for tr in tbl.select("tr"):
                th, td = tr.select_one("th"), tr.select_one("td")
                if th and td and _clean(th.get_text()) == "勤務地":
                    data["勤務地"] = _text(td)
                    break
            break

        # 会社情報テーブル
        hq_addr = ""
        company_tbl = soup.select_one("table.jobOfferTable.thL")
        if company_tbl:
            for tr in company_tbl.select("tr"):
                th, td = tr.select_one("th"), tr.select_one("td")
                if not th or not td:
                    continue
                key = _clean(th.get_text())
                val = _text(td)
                if key == "設立":
                    data[Schema.OPEN_DATE] = val
                elif key == "代表者":
                    data[Schema.REP_NM] = val
                elif key == "従業員数":
                    data[Schema.EMP_NUM] = val
                elif key == "資本金":
                    data[Schema.CAP] = val
                elif key == "売上高":
                    data["売上高"] = val
                elif key == "事業内容":
                    data[Schema.LOB] = val
                elif key == "本社所在地":
                    full = val
                    m_post = _POSTAL.search(full)
                    if m_post:
                        data[Schema.POST_CODE] = f"{m_post.group(1)}-{m_post.group(2)}"
                        full = _clean(full[:m_post.start()] + " " + full[m_post.end():])
                    m_pref = _PREF_PATTERN.search(full)
                    if m_pref:
                        data[Schema.PREF] = m_pref.group(1)
                        full = _clean(full[m_pref.start():])
                    data[Schema.ADDR] = full
                    hq_addr = full
                elif "ホームページ" in key:
                    a = td.select_one("a[href]")
                    href = a.get("href", "") if a else ""
                    if href.startswith("http") and "mynavi.jp" not in href:
                        data[Schema.HP] = href
                    else:
                        data[Schema.HP] = val

        # 郵便番号: 本社所在地に無ければ、問い合わせ欄の住所が本社と一致する場合のみ採用
        if not data.get(Schema.POST_CODE) and hq_addr:
            for tr in soup.select("table.jobOfferTable-howToApply tr"):
                th, td = tr.select_one("th"), tr.select_one("td")
                if not th or not td or "問い合わせ" not in th.get_text():
                    continue
                txt = _text(td)
                m_post = _POSTAL.search(txt)
                if m_post:
                    after = _nospace(txt[m_post.end():])
                    key = _nospace(hq_addr)[:15]
                    if key and after.startswith(key):
                        data[Schema.POST_CODE] = f"{m_post.group(1)}-{m_post.group(2)}"
                break

        if not data.get(Schema.NAME):
            return None
        return data


if __name__ == "__main__":
    import logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Tenshoku5Scraper()
    scraper.execute("https://tenshoku.mynavi.jp/list/kwカスタマーサクセス/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
