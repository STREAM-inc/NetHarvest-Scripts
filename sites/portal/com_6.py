"""
開店閉店.com 最新(運営会社・代表者付き) — 開店記事の店舗情報

取得対象:
    - kaiten-heiten.com の【開店】記事 (オープン日 2026-06-18 以降)
    - 名称/都道府県/郵便番号/住所/TEL/HP/営業時間/定休日/アクセス(本文 table#address)
    - 運営会社/代表者名 (リード文冒頭「株式会社○○（代表取締役：△△）は、」から抽出。無い記事は空)
    - オープン日 (本文 h3「○○県○○市 YYYY年M月D日（曜）オープン」)
    - 業種 (パンくずの業種カテゴリ階層)

取得フロー:
    1. 起点 url (/area-open/) を取得し「開店情報」カテゴリ (/category/open/) の URL を導出
       ※ /area-open/ の地域別リンクはすべて ?s= 付きで robots.txt Disallow のため使わない
    2. /category/open/page/N/ を投稿日の新しい順に巡回 (1ページ24件)
    3. 【開店】記事の詳細を取得し即 yield
    4. オープン日が 2026-06-18 より前の記事が連続 STOP_STREAK 件続いたら打ち切り

アクセス間隔: REQUEST_INTERVAL=6秒 (全実取得の最小間隔)。UA は StaticCrawler 既定のブラウザUA。

実行方法:
    python scripts/sites/portal/com_6.py
    docker compose exec worker python /app/bin/run_flow.py --site-id com_6
"""

import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

_PREFS = (
    "北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|神奈川県|"
    "新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|大阪府|兵庫県|"
    "奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|福岡県|佐賀県|長崎県|"
    "熊本県|大分県|宮崎県|鹿児島県|沖縄県"
)
_PREF_RE = re.compile(rf"^\s*({_PREFS})")
_ZIP_RE = re.compile(r"〒?\s*(\d{3})\s*[-‐－ー−]\s*(\d{4})")
_DATE_RE = re.compile(r"(\d{4})年\s*(\d{1,2})月(?:\s*(\d{1,2})日)?")
# リード文冒頭: 「株式会社○○（本社：…、代表取締役社長：△△ 所在地：…）は、」
_LEAD_RE = re.compile(r"^\s*([^（(）)、。「」\s][^（(）)、。「」]{0,60}?)\s*[（(]([^）)]*?代表[^）)]*)[）)]")
_REP_RE = re.compile(r"代表[^：:、，,）)]{0,12}[：:]\s*([^、，,）)：:]+)")
_REP_CUT_RE = re.compile(r"\s*(所在地|本社|本店|住所|設立|URL|ＵＲＬ).*$")
_SNS_RE = re.compile(r"instagram\.com|twitter\.com|x\.com|facebook\.com|tiktok\.com|line\.me|lin\.ee|youtube\.com")
_NON_INDUSTRY = {
    "開店情報", "閉店情報", "北海道", "東北", "関東・甲信越", "東海・北陸", "近畿", "中国", "四国", "九州・沖縄",
} | {p[:-1] for p in _PREFS.split("|") if p != "北海道"}


class Com6(StaticCrawler):
    """開店閉店.com 最新(運営会社・代表者付き) スクレイパー"""

    DELAY = 0.0
    ITEM_DELAY = 0
    REQUEST_INTERVAL = 6.0  # 備考: アクセス間隔 5〜10秒以上
    EXTRA_COLUMNS = ["運営会社", "オープン日", "開店閉店区分", "業種", "アクセス"]

    CUTOFF = (2026, 6, 18)  # オープン日がこれより前の記事は対象外
    STOP_STREAK = 48        # 対象外(オープン日が CUTOFF より前)が連続したら打ち切り (約2ページ分)
    MAX_PAGES = 9000

    def parse(self, url: str):
        open_cat = self._find_open_category(url)
        old_streak = 0
        seen = set()
        for page in range(1, self.MAX_PAGES + 1):
            list_url = open_cat if page == 1 else urljoin(open_cat, f"page/{page}/")
            soup = self.get_soup(list_url)
            if soup is None:
                break
            links = soup.select("article a.post_links[href]")
            if not links:
                break
            for a in links:
                title = (a.get("title") or a.get_text(" ", strip=True)).strip()
                href = urljoin(list_url, a["href"])
                if not title.startswith("【開店】") or href in seen:
                    continue
                seen.add(href)
                item = self._parse_detail(href)
                if item is None:
                    continue
                ymd = item.pop("_open_tuple")
                if ymd is not None and self._is_before_cutoff(ymd):
                    old_streak += 1
                    if old_streak >= self.STOP_STREAK:
                        self.logger.info("オープン日が %s より前の記事が %d 件連続したため打ち切り", self.CUTOFF, old_streak)
                        return
                    continue
                old_streak = 0
                yield item
            if not soup.select_one("a.next.page-numbers, a.next"):
                break

    def _find_open_category(self, url: str) -> str:
        soup = self.get_soup(url)
        if soup is not None:
            # 地域別ページのリンク文言 (都道府県・北海道の市名) を業種判定の除外語に使う
            main = soup.select_one(".mainarea") or soup
            self._area_words = {a.get_text(strip=True) for a in main.select('a[href*="/category/"]')}
            for a in soup.select('a[href*="/category/open/"]'):
                href = a["href"].split("?")[0]
                if href.rstrip("/").endswith("/category/open"):
                    return urljoin(url, href)
        return urljoin(url, "/category/open/")

    def _is_before_cutoff(self, ymd: tuple) -> bool:
        y, m, d = ymd
        if d is None:
            return (y, m) < self.CUTOFF[:2]
        return (y, m, d) < self.CUTOFF

    def _parse_detail(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            return None
        main = soup.select_one(".mainarea") or soup
        h1 = main.select_one("h1")
        title = h1.get_text(" ", strip=True) if h1 else ""
        m = re.match(r"^【(開店|閉店)】\s*(.*)$", title)
        kubun, name = (m.group(1), m.group(2).strip()) if m else ("", title)
        if kubun and kubun != "開店":
            return None

        # 本文 table#address
        rows = {}
        hp = ""
        table = main.select_one("table#address")
        if table:
            for tr in table.select("tr"):
                tds = tr.find_all("td")
                if len(tds) < 2:
                    continue
                label = tds[0].get_text(strip=True)
                rows[label] = re.sub(r"\s+", " ", tds[1].get_text(" ", strip=True)).strip()
                if label == "HP":
                    hrefs = [x["href"].strip() for x in tds[1].select("a[href]") if x["href"].strip().startswith("http")]
                    non_sns = [h for h in hrefs if not _SNS_RE.search(h)]
                    hp = (non_sns or hrefs or [""])[0]

        addr_raw = rows.get("住所", "")
        post_code = ""
        zm = _ZIP_RE.search(addr_raw)
        if zm:
            post_code = f"{zm.group(1)}-{zm.group(2)}"
            addr_raw = (addr_raw[:zm.start()] + addr_raw[zm.end():])
        addr = re.sub(r"\s+", " ", addr_raw).strip()

        # オープン日 h3「○○県○○市 YYYY年M月D日（曜）オープン」
        open_date, open_tuple, h3_text = "", None, ""
        for h3 in main.select("h3"):
            t = h3.get_text(" ", strip=True)
            if "オープン" in t or "開店" in t:
                dm = _DATE_RE.search(t)
                if dm:
                    h3_text = t
                    y, mo = int(dm.group(1)), int(dm.group(2))
                    d = int(dm.group(3)) if dm.group(3) else None
                    open_tuple = (y, mo, d)
                    open_date = f"{y:04d}-{mo:02d}-{d:02d}" if d else f"{y:04d}-{mo:02d}"
                    break

        pm = _PREF_RE.match(addr) or _PREF_RE.match(h3_text)
        pref = pm.group(1) if pm else ""

        # 運営会社・代表者 (リード文冒頭の段落のみ)
        company, rep = "", ""
        for p in main.select("p"):
            t = p.get_text(" ", strip=True)
            if not t:
                continue
            lm = _LEAD_RE.match(t)
            if lm:
                company = lm.group(1).strip()
                rm = _REP_RE.search(lm.group(2))
                if rm:
                    rep = _REP_CUT_RE.sub("", rm.group(1)).strip()
            break

        # 業種: 記事のカテゴリタグから地域/都道府県/開店情報を除いたもの (親→子の順)
        exclude = _NON_INDUSTRY | getattr(self, "_area_words", set())
        tags = sorted(
            {(a["href"], a.get_text(strip=True)) for a in main.select('.post_cat a[href*="/category/"]')}
        )
        cats = [t for _, t in tags if t and t not in exclude]

        return {
            Schema.URL: url,
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.POST_CODE: post_code,
            Schema.ADDR: addr,
            Schema.TEL: rows.get("電話番号", ""),
            Schema.HP: hp,
            "運営会社": company,
            Schema.REP_NM: rep,
            "オープン日": open_date,
            "開店閉店区分": kubun,
            "業種": "/".join(dict.fromkeys(cats)),
            Schema.TIME: rows.get("営業時間", ""),
            Schema.HOLIDAY: rows.get("定休日", ""),
            "アクセス": rows.get("アクセス", ""),
            "_open_tuple": open_tuple,
        }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = Com6()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://kaiten-heiten.com/area-open/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
