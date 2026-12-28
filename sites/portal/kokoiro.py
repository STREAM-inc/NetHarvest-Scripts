# scripts/sites/portal/kokoiro.py
"""
ココイロ (kokoiro.jp) — 地域に根ざした愛されお店ガイド

取得対象:
    - 全国の掲載店舗 (約5,560店。URL が /shop/demo- で始まるデモ店舗は除外)
    - 名称・都道府県・住所・エリア・カテゴリ・営業時間・定休日・HP・Instagram・
      予約サイトURL・公式LINE・店舗ページURL
    - 電話番号は店舗ページに掲載が無いため取得しない
    - 紹介文・サービス説明 (自由記述) は著作権リスクのため取得しない

取得フロー:
    {url}wp-sitemap.xml → wp-sitemap-posts-shop-N.xml → /shop/{slug}/ 詳細
    詳細の「店舗情報」ブロック (dl.cf-block03-item の dt/dd) を解析し、取得即 yield。

    リンク欄はラベルが店舗ごとに自由入力 (「予約サイト」「公式LINE」「Instagram」
    「食べログ」「hotpepper beauty」「オンラインショップ」等) のため、URL ドメインと
    ラベルで振り分ける。

実行方法:
    python scripts/sites/portal/kokoiro.py
    docker compose exec worker python /app/bin/run_flow.py --site-id kokoiro
"""

import re
import sys
import warnings
from pathlib import Path
from urllib.parse import urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from bs4 import XMLParsedAsHTMLWarning
from src.const.schema import Schema

warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

_PREF_RE = re.compile(r"^(北海道|東京都|京都府|大阪府|.{2,3}県)")

# 予約サイトとして扱うドメイン (ラベルに「予約」が無くても予約サイト扱い)
_RESERVE_DOMAINS = (
    "beauty.hotpepper.jp", "hotpepper.jp", "tabelog.com", "gnavi.co.jp",
    "retty.me", "ikyu.com", "airrsv.net", "coubic.com", "reserva.be",
    "crm-s.net", "minimodel.jp", "rakuten.co.jp/beauty", "beauty.rakuten.co.jp",
    "epark.jp", "jalan.net", "rurubu", "toreta.in", "ebica.jp", "tablecheck.com",
    "stores.jp/reserve", "select-type.com", "eparkbeauty", "salonboard",
)


class Kokoiro(StaticCrawler):
    """ココイロ スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["エリア", "予約サイトURL", "その他リンク", "店舗ページURL"]

    def parse(self, url: str):
        index = self.get_soup(urljoin(url, "wp-sitemap.xml"))
        if index is None:
            return
        shop_maps = [
            loc.get_text(strip=True)
            for loc in index.find_all("loc")
            if "wp-sitemap-posts-shop-" in loc.get_text()
        ]

        seen = set()
        for sm in shop_maps:
            soup = self.get_soup(sm)
            if soup is None:
                continue
            shop_urls = []
            for loc in soup.find_all("loc"):
                u = loc.get_text(strip=True)
                path = urlparse(u).path
                if not path.startswith("/shop/") or path.startswith("/shop/demo-"):
                    continue
                if u in seen:
                    continue
                seen.add(u)
                shop_urls.append(u)
            self.total_items = (self.total_items or 0) + len(shop_urls)

            for shop_url in shop_urls:
                item = self._parse_detail(shop_url)
                if item:
                    yield item

    def _parse_detail(self, shop_url: str):
        soup = self.get_soup(shop_url)
        if soup is None:
            return None
        block = soup.select_one(".cf-block03")
        if block is None:
            return None

        # デモアカウント (エリア /area/demo/) の取りこぼし防止
        area_links = block.select(".cf-block03-item--area a")
        if any("/area/demo/" in (a.get("href") or "") for a in area_links):
            return None

        name_el = block.select_one("h3.cf-block03-ttl")
        name = name_el.get_text(strip=True) if name_el else ""

        fields = {}
        for dl in block.select("dl.cf-block03-item"):
            dt, dd = dl.find("dt"), dl.find("dd")
            if not dt or not dd:
                continue
            label = dt.get_text(strip=True)
            fields[label] = " ".join(dd.get_text(" ", strip=True).split())

        addr = fields.get("住所", "")
        post_code = ""
        m = re.match(r"^〒?\s*(\d{3})[-‐－ー]?(\d{4})\s*", addr)
        if m:
            post_code = f"{m.group(1)}-{m.group(2)}"
            addr = addr[m.end():].strip()
        areas = [a.get_text(strip=True) for a in area_links]
        categories = [a.get_text(strip=True) for a in block.select(".cf-block03-item--category a")]

        pref = ""
        for a in areas:
            if _PREF_RE.match(a) and len(a) <= 4:
                pref = a
                break
        if not pref:
            m = _PREF_RE.match(addr)
            pref = m.group(1) if m else ""

        hp, insta, line = "", "", ""
        reserves, others = [], []
        for a in block.select("a.cf-block03-item-link"):
            href = (a.get("href") or "").strip()
            if not href.startswith("http"):
                continue
            label = a.get_text(strip=True)
            low = href.lower()
            host = urlparse(low).netloc
            if "instagram.com" in host:
                insta = insta or href
            elif host.endswith("line.me") or host == "lin.ee":
                line = line or href
            elif "予約" in label or any(d in low for d in _RESERVE_DOMAINS):
                reserves.append(href)
            elif not hp and re.search(r"HP|ホームページ|公式サイト|ウェブサイト|Web|web|サイト", label):
                hp = href
            else:
                others.append(href)
        # HP ラベルが無い場合、SNS 以外の最初のリンク (オンラインショップ等) を HP とする
        sns_hosts = ("facebook.com", "twitter.com", "x.com", "tiktok.com", "youtube.com", "ameblo.jp")
        if not hp:
            for i, h in enumerate(others):
                if not any(s in urlparse(h.lower()).netloc for s in sns_hosts):
                    hp = others.pop(i)
                    break

        return {
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.POST_CODE: post_code,
            Schema.ADDR: addr,
            Schema.CAT_SITE: "/".join(categories),
            Schema.TIME: fields.get("営業時間", ""),
            Schema.HOLIDAY: fields.get("定休日", ""),
            Schema.HP: hp,
            Schema.INSTA: insta,
            Schema.LINE: line,
            Schema.URL: shop_url,
            "エリア": "/".join(areas),
            "予約サイトURL": " ".join(reserves),
            "その他リンク": " ".join(others),
            "店舗ページURL": shop_url,
        }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = Kokoiro()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://kokoiro.jp/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
