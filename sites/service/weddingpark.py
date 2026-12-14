"""
ウエディングパーク 結婚式場一覧 — 全国の結婚式場（会場）を 1 行 = 1 会場で取得する。

取得対象:
    - 全国の結婚式場（sitemap-place.xml に載る会場ページ /{8桁16進ID}/ のみ。
      ドレス店・フォトスタジオ・結婚相談所等は別サイト/別パスのため含まれない）

取得フロー:
    1. {url}sitemap-place.xml で全会場 ID を列挙 (total_items 用)
    2. {url}grouplist/ の各グループページ (運営会社・式場ブランド単位, ページ送り無し) を巡回し、
       掲載会場を詳細取得 → 運営会社・グループ名を付けて即 yield
    3. どのグループにも属さない残りの会場を sitemap 順に詳細取得 → yield (運営会社は空)

    詳細ページ: 基本情報 table.hall-data__table (会場名/会場住所/会場電話番号/営業日時/最寄り駅)、
    会場種別は .hall-header__info-type 先頭リンク、都道府県は同ブロックの /hall/pNN/ リンク、
    口コミは JSON-LD LocalBusiness.aggregateRating。

注意:
    - 会場ページに「運営会社」欄は無い。サイトの「結婚式場グループリスト」(運営会社名
      または式場ブランド) を運営会社・グループとして付与する。複数グループに載る会場は先勝ち。
    - 公式サイトへのリンクは広告クリック計測用リダイレクト (clmr.weddingpark.net) のみで、
      実 URL はページ上に無い。リダイレクトを辿ると広告クリックとして計上されるため辿らず、
      HP は空・「公式サイト掲載」列に掲載有無のみ出す。

実行方法:
    python scripts/sites/service/weddingpark.py
    docker compose exec worker python /app/bin/run_flow.py --site-id weddingpark
"""

import json
import re
import sys
import warnings
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

from bs4 import XMLParsedAsHTMLWarning

warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)  # sitemap.xml を get_soup で読むため

_VENUE_URL_RE = re.compile(r"^https?://www\.weddingpark\.net/([0-9a-f]{8})/$")
_PREF_LINK_RE = re.compile(r"/hall/p\d+/$")
_ENDED_RE = re.compile(r"（ウエディング取扱終了）")
_KANA_RE = re.compile(r"（([ァ-ヶーｦ-ﾟ・･\s　A-Za-zＡ-Ｚａ-ｚ0-9０-９&＆\.．'’\-－]+)）\s*$")
_POST_RE = re.compile(r"〒?\s*(\d{3})-?(\d{4})")
_PREFS = (
    "北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|"
    "神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|"
    "大阪府|兵庫県|奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|"
    "福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県"
)
_PREF_RE = re.compile(rf"^({_PREFS})")
_TEL_RE = re.compile(r"0\d{1,4}-\d{1,4}-\d{3,4}|0\d{9,10}")


class WeddingparkScraper(StaticCrawler):
    """ウエディングパーク 結婚式場スクレイパー"""

    DELAY = 1.0
    CONTINUE_ON_ERROR = True
    EXTRA_COLUMNS = ["運営会社・グループ", "公式サイト掲載", "最寄り駅", "収容人数"]

    def parse(self, url: str):
        venue_ids = self._venue_ids_from_sitemap(urljoin(url, "sitemap-place.xml"))
        self.total_items = len(venue_ids)
        seen: set[str] = set()

        # 1) グループ (運営会社・式場ブランド) 経由
        for group_url, group_name in self._groups(urljoin(url, "grouplist/")):
            soup = self.get_soup(group_url)
            if soup is None:
                continue
            for a in soup.select("a.search-result-unit__link[href]"):
                m = _VENUE_URL_RE.match(urljoin(url, a["href"]))
                if not m or m.group(1) in seen:
                    continue
                seen.add(m.group(1))
                item = self._scrape_detail(urljoin(url, f"{m.group(1)}/"), group_name)
                if item:
                    yield item

        # 2) どのグループにも載らない会場
        for vid in venue_ids:
            if vid in seen:
                continue
            seen.add(vid)
            item = self._scrape_detail(urljoin(url, f"{vid}/"), "")
            if item:
                yield item

    def _venue_ids_from_sitemap(self, sitemap_url: str) -> list[str]:
        soup = self.get_soup(sitemap_url)
        if soup is None:
            return []
        ids = []
        for loc in soup.find_all("loc"):
            m = _VENUE_URL_RE.match(loc.get_text(strip=True))
            if m and m.group(1) not in ids:
                ids.append(m.group(1))
        return ids

    def _groups(self, grouplist_url: str) -> list[tuple[str, str]]:
        soup = self.get_soup(grouplist_url)
        if soup is None:
            return []
        groups, seen = [], set()
        for a in soup.select('a[href*="/grouplist/"]'):
            href = urljoin(grouplist_url, a["href"])
            if not re.search(r"/grouplist/\d+/$", href) or href in seen:
                continue
            seen.add(href)
            groups.append((href, a.get_text(" ", strip=True)))
        return groups

    @staticmethod
    def _tel(text: str) -> str:
        m = _TEL_RE.search(text)
        return m.group(0) if m else ""

    def _scrape_detail(self, url: str, group_name: str) -> dict | None:
        soup = self.get_soup(url)
        if soup is None:
            return None

        rows: dict[str, object] = {}
        for tr in soup.select("table.hall-data__table tr"):
            th, td = tr.find("th"), tr.find("td")
            if th and td:
                rows.setdefault(th.get_text("", strip=True), td)

        # 会場名 (+カナ)
        name, kana = "", ""
        name_td = rows.get("会場名")
        if name_td is not None:
            raw = name_td.get_text("", strip=True)
            raw = re.sub(r"[\[［].*$", "", raw).strip()
            mk = _KANA_RE.search(raw)
            if mk:
                kana = mk.group(1).strip()
                raw = raw[: mk.start()].strip()
            name = raw
        if not name:
            h1 = soup.select_one("h1")
            name = h1.get_text(" ", strip=True) if h1 else ""
        status = ""
        if _ENDED_RE.search(name):
            status = "ウエディング取扱終了"
            name = _ENDED_RE.sub("", name).strip()
        if not name:
            return None

        # 住所
        post, addr = "", ""
        addr_td = rows.get("会場住所")
        if addr_td is not None:
            code = addr_td.select_one("span.code")
            if code:
                mp = _POST_RE.search(code.get_text())
                if mp:
                    post = f"{mp.group(1)}-{mp.group(2)}"
                code.extract()
            for junk in addr_td.select("span.note, div.table__btn"):
                junk.extract()
            addr = re.sub(r"\s+", " ", addr_td.get_text(" ", strip=True)).strip()

        # 種別・都道府県 (ヘッダー)
        cat, pref = "", ""
        info = soup.select_one(".hall-header__info-type")
        if info:
            first = info.find("a")
            if first and "/osusume/" in first.get("href", ""):
                cat = first.get_text(strip=True)
            for a in info.find_all("a", href=True):
                if _PREF_LINK_RE.search(a["href"]):
                    pref = a.get_text(strip=True)
                    break
        if not _PREF_RE.fullmatch(pref):
            pref = ""  # 「石川全域」等のエリア名は都道府県ではない
        mpref = _PREF_RE.match(addr)
        if mpref:
            pref = mpref.group(1)
            addr = addr[mpref.end():].strip()

        # 口コミ (JSON-LD)
        score, rev = "", ""
        for sc in soup.find_all("script", type="application/ld+json"):
            try:
                data = json.loads(sc.string or "")
            except (ValueError, TypeError):
                continue
            if isinstance(data, dict) and data.get("@type") == "LocalBusiness":
                agg = data.get("aggregateRating") or {}
                score = str(agg.get("ratingValue") or "")
                rev = str(agg.get("ratingCount") or "")
                if not post and isinstance(data.get("address"), dict):
                    pc = str(data["address"].get("postalCode") or "")
                    if re.fullmatch(r"\d{7}", pc):
                        post = f"{pc[:3]}-{pc[3:]}"
                break

        def cell(label: str) -> str:
            td = rows.get(label)
            return re.sub(r"\s+", " ", td.get_text(" ", strip=True)).strip() if td is not None else ""

        station = ""
        st_td = rows.get("最寄り駅")
        if st_td is not None:
            stations = [a.get_text(strip=True) for a in st_td.select("li a")]
            station = "/".join(stations) if stations else cell("最寄り駅")

        capacity = ""
        cap_el = soup.select_one(".hall-header__info-capacity, .hall-header__capacity")
        if cap_el:
            capacity = cap_el.get_text(" ", strip=True)
        cap_td = rows.get("会場数・収容人数")
        if not capacity and cap_td is not None:
            # 会場数 + 着席/立席の人数のみ。span.sub 等の補足文 (自由記述) は除外
            parts = [t.strip() for t in cap_td.find_all(string=True, recursive=False) if t.strip()]
            for dl in cap_td.select("dl"):
                for dt in dl.find_all("dt"):
                    dd = dt.find_next_sibling("dd")
                    if dd:
                        parts.append(dt.get_text(strip=True) + re.sub(r"\s+", "", dd.get_text(strip=True)))
            capacity = " ".join(parts)

        has_hp = bool(soup.select_one('a.wcl_cv[href*="id="][href*="adt=officialhp"][href*="t=place&"]'))

        return {
            Schema.NAME: name,
            Schema.NAME_KANA: kana,
            Schema.PREF: pref,
            Schema.POST_CODE: post,
            Schema.ADDR: addr,
            Schema.TEL: self._tel(cell("会場電話番号")),
            Schema.HP: "",
            Schema.CAT_SITE: cat,
            Schema.TIME: cell("営業日時"),
            Schema.STS_NM: status,
            Schema.SCORES: score,
            Schema.REV_SCR: rev,
            Schema.URL: url,
            "運営会社・グループ": group_name,
            "公式サイト掲載": "あり" if has_hp else "",
            "最寄り駅": station,
            "収容人数": capacity,
        }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = WeddingparkScraper()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://www.weddingpark.net/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
