# scripts/sites/corporate/jewa.py
"""
日本配線システム工業会 (JEWA) — 会員企業一覧

取得対象:
    - 正会員 (あ行〜わ行の10ページ) と賛助会員 (1ページ) の全会員企業 (約44社)

取得フロー:
    1. 引数 url (list_a.html) を取得
    2. 左メニュー「会員企業一覧」の list_*.html リンクを url 基準で解決し、全11ページを順に巡回
    3. 各ページの table.tbl_b (1社=1テーブル、th/td ペア) を解析して即 yield
       詳細ページは無い (社名リンクは各社の公式HP)

注意:
    - ページは Shift_JIS だが Content-Type に charset が無いため cp932 で明示デコードする
    - 会員区分はページの h1 (「正会員　あ行」/「賛助会員」) から判定
    - 「本店所在地」は一部企業のみ (パナソニックEW等)。FAX は一部欠落・「―」表記あり

実行方法:
    python scripts/sites/corporate/jewa.py
    docker compose exec worker python /app/bin/run_flow.py --site-id jewa
"""

import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from bs4 import BeautifulSoup

from src.framework.static import StaticCrawler
from src.const.schema import Schema

_PREFS = (
    "北海道", "青森県", "岩手県", "宮城県", "秋田県", "山形県", "福島県", "茨城県", "栃木県",
    "群馬県", "埼玉県", "千葉県", "東京都", "神奈川県", "新潟県", "富山県", "石川県", "福井県",
    "山梨県", "長野県", "岐阜県", "静岡県", "愛知県", "三重県", "滋賀県", "京都府", "大阪府",
    "兵庫県", "奈良県", "和歌山県", "鳥取県", "島根県", "岡山県", "広島県", "山口県", "徳島県",
    "香川県", "愛媛県", "高知県", "福岡県", "佐賀県", "長崎県", "熊本県", "大分県", "宮崎県",
    "鹿児島県", "沖縄県",
)
_CITY_PREF = {
    "札幌市": "北海道", "仙台市": "宮城県", "さいたま市": "埼玉県", "千葉市": "千葉県",
    "横浜市": "神奈川県", "川崎市": "神奈川県", "相模原市": "神奈川県", "新潟市": "新潟県",
    "静岡市": "静岡県", "浜松市": "静岡県", "名古屋市": "愛知県", "京都市": "京都府",
    "大阪市": "大阪府", "堺市": "大阪府", "神戸市": "兵庫県", "岡山市": "岡山県",
    "広島市": "広島県", "北九州市": "福岡県", "福岡市": "福岡県", "熊本市": "熊本県",
}
_LIST_HREF =re.compile(r"list_[a-z]+\.html$")
_EMPTY = {"", "―", "－", "-", "—"}


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").replace("　", " ")).strip()


def _split_addr(td) -> tuple[str, str, str]:
    """〒xxx-xxxx<br>住所 → (郵便番号, 都道府県, 住所)。"""
    raw = _clean(td.get_text(" ", strip=True)) if td else ""
    post = ""
    m = re.search(r"〒?\s*(\d{3}-?\d{4})", raw)
    if m:
        post = m.group(1)
        raw = _clean(raw[m.end():])
    pref = next((p for p in _PREFS if raw.startswith(p)), "")
    if not pref:
        # 住所が政令市から始まる (都道府県省略) ケースの補完。住所自体は原文のまま
        pref = next((p for c, p in _CITY_PREF.items() if raw.startswith(c)), "")
    return post, pref, raw


class Jewa(StaticCrawler):
    """日本配線システム工業会 会員企業一覧 スクレイパー"""

    DELAY = 1.5
    EXTRA_COLUMNS = ["FAX", "営業品目", "会員区分", "本店所在地"]

    def _soup_sjis(self, url: str):
        resp = self.session.get(url, timeout=self.TIMEOUT)
        resp.raise_for_status()
        resp.encoding = "cp932"
        return BeautifulSoup(resp.text, "html.parser")

    def parse(self, url: str):
        soup = self._soup_sjis(url)

        # 巡回対象: 引数 url を先頭に、左メニューの list_*.html を url 基準で解決
        pages = [url]
        menu = soup.select("#menuL a[href]") or soup.select("a[href]")
        for a in menu:
            href = a.get("href", "").strip()
            if _LIST_HREF.search(href):
                full = urljoin(url, href)
                if full not in pages:
                    pages.append(full)

        seen = set()
        for i, page_url in enumerate(pages):
            page_soup = soup if i == 0 else self._soup_sjis(page_url)
            yield from self._parse_page(page_soup, page_url, seen)

    def _parse_page(self, soup, page_url: str, seen: set):
        h1 = soup.select_one(".contents_R h1") or soup.find("h1")
        h1_text = _clean(h1.get_text()) if h1 else ""
        member_type = "賛助会員" if "賛助" in h1_text else ("正会員" if "正会員" in h1_text else "")

        for table in soup.select("table.tbl_b"):
            rows = {}
            for tr in table.select("tr"):
                th, td = tr.find("th"), tr.find("td")
                if th and td:
                    rows[re.sub(r"\s+", "", th.get_text())] = td

            name_td = rows.get("社名")
            if not name_td:
                continue
            name = _clean(name_td.get_text())
            if not name or name in seen:
                continue
            seen.add(name)

            a = name_td.find("a", href=True)
            hp = a["href"].strip() if a else ""

            rep_raw = _clean(rows["代表者名"].get_text()) if "代表者名" in rows else ""
            rep, pos = rep_raw, ""
            m = re.match(r"^(.*?)\s*[（(]([^）)]*)[）)]\s*$", rep_raw)
            if m:
                rep, pos = m.group(1), m.group(2)
            # 均等割付の全角スペース除去 (「橋　本　幸一郎」→「橋本 幸一郎」は判別不能なため詰める)
            rep = re.sub(r"\s+", "", rep)

            post, pref, addr = _split_addr(rows.get("本社所在地"))
            head_post, _, head_addr = _split_addr(rows.get("本店所在地"))
            if not addr and head_addr:
                # 本社所在地が無い場合は本店所在地で補完
                post, pref, addr = _split_addr(rows.get("本店所在地"))
                head_addr = ""
            head_office = f"〒{head_post} {head_addr}".strip() if head_post else head_addr

            tel = _clean(rows["TEL"].get_text()) if "TEL" in rows else ""
            fax = _clean(rows["FAX"].get_text()) if "FAX" in rows else ""
            if fax in _EMPTY:
                fax = ""
            products = _clean(rows["営業品目"].get_text()) if "営業品目" in rows else ""

            yield {
                Schema.URL: page_url,
                Schema.NAME: name,
                Schema.REP_NM: rep,
                Schema.POS_NM: pos,
                Schema.POST_CODE: post,
                Schema.PREF: pref,
                Schema.ADDR: addr,
                Schema.TEL: tel,
                Schema.HP: hp,
                "FAX": fax,
                "営業品目": products,
                "会員区分": member_type,
                "本店所在地": head_office,
            }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = Jewa()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://www.jewa.or.jp/about/list/list_a.html")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
