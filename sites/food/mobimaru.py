# scripts/sites/food/mobimaru.py
"""
モビマル — キッチンカー一覧

取得対象:
    - モビマル掲載のキッチンカー（沖縄県のみで出店する店舗は除外）

取得フロー:
    一覧 {url}?page=N (30件/ページ) で店舗IDを収集
    → 詳細 /mobile_shops/{ID} を1件ずつ取得して即 yield
    - robots.txt の Crawl-delay 3 に従い、全リクエスト間隔を 3 秒以上空ける (REQUEST_INTERVAL)
    - TEL・住所はサイトに掲載なし

実行方法:
    # ローカルテスト
    python scripts/sites/food/mobimaru.py

    # Prefect Flow 経由
    docker compose exec worker python /app/bin/run_flow.py --site-id mobimaru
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

_DETAIL_RE = re.compile(r"^/mobile_shops/(\d+)/?$")
_YM_RE = re.compile(r"^\s*(\d{4})年(\d{1,2})月\s*$")
_MD_RE = re.compile(r"(\d{1,2})月(\d{1,2})日\s*(\([^)]*\))?")


def _txt(el) -> str:
    return el.get_text(" ", strip=True) if el else ""


class Mobimaru(StaticCrawler):
    """モビマル スクレイパー"""

    DELAY = 0
    ITEM_DELAY = 0
    REQUEST_INTERVAL = 3.0  # robots.txt Crawl-delay: 3
    EXTRA_COLUMNS = [
        "出店地域",
        "出店形態",
        "運営会社",
        "出店実績",
        "メニュータグ",
        "メニュー",
        "店舗の特徴",
        "店舗コメント",
        "出店スケジュール",
    ]

    def parse(self, url: str):
        base = url.split("?")[0].rstrip("/")
        seen: set[str] = set()
        page = 1
        while True:
            list_url = base if page == 1 else f"{base}?page={page}"
            soup = self.get_soup(list_url)
            if soup is None:
                break
            if page == 1:
                m = re.search(r"([\d,]+)台", soup.get_text(" ", strip=True))
                if m:
                    self.total_items = int(m.group(1).replace(",", ""))

            ids = []
            for a in soup.select(".cv1-cardMobileShop a.cv1-cardMobileShop__titleContainer[href]"):
                m = _DETAIL_RE.match(a["href"].split("?")[0])
                if m and m.group(1) not in seen:
                    seen.add(m.group(1))
                    ids.append(m.group(1))
            if not ids:
                break  # カード無し or 範囲外ページで既出IDのみ

            for shop_id in ids:
                detail_url = urljoin(base + "/", shop_id)
                item = self._parse_detail(detail_url)
                if item:
                    yield item
            page += 1

    def _parse_detail(self, url: str) -> dict | None:
        soup = self.get_soup(url)
        if soup is None:
            return None
        name = _txt(soup.select_one("h1.pageHeader__title"))
        if not name:
            return None

        info: dict[str, object] = {}
        for row in soup.select("dl.information__list .information__row"):
            label = _txt(row.select_one("dt.information__th"))
            dd = row.select_one("dd.information__td")
            if not label or dd is None:
                continue
            links = [_txt(a) for a in dd.select("a.information__link")]
            info[label] = links if links else _txt(dd)

        def _val(key: str) -> str:
            v = info.get(key, "")
            if isinstance(v, list):
                v = "、".join(x for x in v if x)
            return "" if v in ("－", "-", "ー") else v

        prefs = info.get("出店地域") or []
        if isinstance(prefs, str):
            prefs = [p for p in re.split(r"[、,\s]+", prefs) if p]
        # 備考: 沖縄のみ出店の店舗は除外
        if prefs and all(p == "沖縄県" for p in prefs):
            self.logger.info("沖縄のみ出店のため除外: %s", url)
            return None

        menu = soup.select_one("section.menu")
        genres, tags, menus = [], [], []
        if menu:
            genres = [_txt(a) for a in menu.select(".menu__tags a.cv1-tagLabel")]
            tags = [_txt(a).lstrip("#") for a in menu.select(".menu__tags a.cv1-tagRound")]
            for card in menu.select("article.menuCard"):
                title = _txt(card.select_one(".menuCard__title"))
                price = _txt(card.select_one(".menuCard__priceValue"))
                if title:
                    menus.append(f"{title}:{price}" if price else title)

        features = [_txt(a) for a in soup.select(".feature__featureList .feature__featureItem")]
        comment_el = soup.select_one(".feature__shopComment .feature__shopCommentBody")
        comment = comment_el.get_text("\n", strip=True) if comment_el else ""

        yield_item = {
            Schema.NAME: name,
            Schema.URL: url,
            Schema.PREF: "、".join(prefs),
            Schema.REP_NM: _val("店主の名前"),
            Schema.OPEN_DATE: _val("開店日"),
            Schema.CAT_SITE: "、".join(genres),
            "出店地域": "、".join(prefs),
            "出店形態": _val("出店形態"),
            "運営会社": _val("運営会社"),
            "出店実績": _val("出店実績"),
            "メニュータグ": "、".join(tags),
            "メニュー": " | ".join(menus),
            "店舗の特徴": "、".join(f for f in features if f),
            "店舗コメント": comment,
            "出店スケジュール": self._parse_schedule(soup),
        }
        return yield_item

    @staticmethod
    def _parse_schedule(soup) -> str:
        # カレンダー見出し (例: 2026年11月) から 月→年 を対応付ける
        month_year: dict[int, int] = {}
        for s in soup.find_all(string=_YM_RE):
            m = _YM_RE.match(s.strip())
            month_year.setdefault(int(m.group(2)), int(m.group(1)))

        entries = []
        for meta in soup.select(".scheduleList__meta"):
            date_txt = _txt(meta.select_one(".scheduleList__dateSp"))
            m = _MD_RE.search(date_txt)
            if m:
                mon, day = int(m.group(1)), int(m.group(2))
                year = month_year.get(mon)
                date = f"{year}/{mon:02d}/{day:02d}" if year else f"{mon:02d}/{day:02d}"
                date += m.group(3) or ""
            else:
                date = date_txt
            place = _txt(meta.select_one(".scheduleList__title"))
            addr = ""
            for row in meta.select(".scheduleList__detailRow"):
                if _txt(row.select_one(".scheduleList__detailLabel")) == "アクセス":
                    addr = _txt(row.select_one(".scheduleList__detailValue"))
            entries.append(" ".join(x for x in (date, place, addr) if x))
        return " | ".join(entries)


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = Mobimaru()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://mobimaru.com/mobile_shops")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
