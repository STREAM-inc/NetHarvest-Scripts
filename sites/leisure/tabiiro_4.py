"""
旅色（お土産・ショッピング） — tabiiro.jp/shopping/

取得対象:
    - 全国のお土産・ショッピング掲載店舗の基本情報
    - 名称 / 名称カナ / TEL / 住所 / 都道府県 / 郵便番号 / 営業時間 / 定休日 / HP /
      支払い方法 / 掲載ページURL / SNS（Instagram・X・Facebook・LINE・TikTok）
    - EXTRA: 店舗コード・市区町村・サイト定義エリア・FAX・駐車場・緯度経度

取得フロー（既存 旅色(宿) tabiiro.py / 旅色レジャー tabiiro_3.py を流用）:
    1. 引数 url（/shopping/）のトップから地域・都道府県一覧
       （/shopping/{region}/ , /shopping/{region}/{pref}/）のリンクを導出する。
    2. 各一覧ページの ul.spot_list > li の「詳細はこちら」リンク
       （/shopping/s/{id}-{slug}/）を列挙する。一覧は静的 HTML（Ajax なし）。
       2026-12 時点では 1 ページに全件（最大 8 件/県）が載りページ送りは無いが、
       念のため rel=next があれば辿る（新規 ID が無ければ停止・上限あり）。
       伊豆箱根など県をまたぐ地域ページと重複するため ID で dedupe する。
    3. 各詳細ページを 1 件ずつ取得して即 yield（Pattern B）。
       - 名称/TEL/郵便番号/都道府県/市区町村/住所/緯度経度: JSON-LD（Store）
       - 名称カナ: h1 span.topTitleKana / エリア: p.topArea（「京都府｜宇治田原」の後半）
       - 公式HP/営業時間/定休日/FAX/駐車場/支払方法/SNS: div.infoWrap 内 dl の dt/dd

備考対応:
    - ジャンル: サイト上に店舗ごとのジャンル（業種）表示・絞り込みが存在しない
      （JSON-LD @type は全店 "Store"、検索フォームにジャンル条件なし）。推測で付けないため空欄。
    - 有料掲載を示す表示: 詳細ページ・一覧に店舗単位の「PR」「広告」等の表示は無い
      （フッターの「自治体向けPRサービス」等のサイト共通リンクのみ）。推測で付けないため項目化しない。
    - 文章の丸ごと取得は禁止: 一覧のキャッチコピー・紹介文、アクセス、商品説明・保存方法は取得しない。
    - 低負荷: DELAY=2.0 秒、逐次取得。

実行方法:
    python scripts/sites/leisure/tabiiro_4.py
    docker compose exec worker python /app/bin/run_flow.py --site-id tabiiro_4
"""

import json
import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

# 詳細 URL: /shopping/s/{id}-{slug}/
_DETAIL_RE = re.compile(r"(/shopping/s/(\d+)-[^/?#]+/)")
# 地域・都道府県一覧: /shopping/{region}/ or /shopping/{region}/{pref}/
_AREA_RE = re.compile(r"^/shopping/[a-z]+/(?:[a-z]+/)?$")
_AREA_EXCLUDE = re.compile(r"^/shopping/(?:theme|brands|article|s|ranking|new|hashtag)/")
_PREF_RE = re.compile(r"(北海道|東京都|(?:大阪|京都)府|.{2,3}?県)")
_TEL_RE = re.compile(r"0\d{1,4}-\d{1,4}-\d{3,4}|0\d{9,10}")
_MAX_LIST_PAGES = 20


class Tabiiro4Scraper(StaticCrawler):
    """旅色（お土産・ショッピング）スクレイパー"""

    DELAY = 2.0
    EXTRA_COLUMNS = [
        "spot_code",   # 店舗コード（URL 内の数字）
        "city",        # 市区町村（JSON-LD addressLocality）
        "area",        # サイト定義エリア（p.topArea の「｜」以降）
        "fax",         # FAX
        "parking",     # 駐車場（例: 40台）
        "latitude",    # 緯度
        "longitude",   # 経度
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        top = self.get_soup(url)
        if top is None:
            raise RuntimeError(f"トップページ取得失敗: {url}")

        area_urls = self._extract_area_urls(top, url)
        self.logger.info("エリア一覧 %d ページ", len(area_urls))

        seen: set[str] = set()
        for area_url in area_urls:
            for detail_url in self._iter_area_details(area_url, url):
                sid = _DETAIL_RE.search(detail_url).group(2)
                if sid in seen:
                    continue
                seen.add(sid)
                try:
                    item = self._scrape_detail(detail_url)
                except Exception as e:  # noqa: BLE001 — 個別アイテムは継続
                    self.logger.warning("詳細ページ処理に失敗: %s — %s", detail_url, e)
                    continue
                if item:
                    yield item

    # ------------------------------------------------------------------ #
    @staticmethod
    def _extract_area_urls(soup, base_url: str) -> list[str]:
        root = urlparse(base_url).path or "/shopping/"
        urls: list[str] = []
        for a in soup.find_all("a", href=True):
            full = urljoin(base_url, a["href"])
            path = urlparse(full).path
            if path == root or not _AREA_RE.match(path) or _AREA_EXCLUDE.match(path):
                continue
            full = urljoin(base_url, path)
            if full not in urls:
                urls.append(full)
        return urls

    def _iter_area_details(self, area_url: str, base_url: str) -> Generator[str, None, None]:
        """一覧ページ（rel=next があれば辿る）から詳細 URL を 1 件ずつ返す。"""
        page_url = area_url
        visited: set[str] = set()
        for _ in range(_MAX_LIST_PAGES):
            if page_url in visited:
                return
            visited.add(page_url)
            soup = self.get_soup(page_url)
            if soup is None:
                self.logger.warning("一覧取得失敗（スキップ）: %s", page_url)
                return
            urls: list[str] = []
            for a in soup.select("ul.spot_list > li a[href]"):
                m = _DETAIL_RE.search(a["href"])
                if m:
                    u = urljoin(base_url, m.group(1))
                    if u not in urls:
                        urls.append(u)
            self.logger.info("%s: %d 件", page_url, len(urls))
            if not urls:
                return
            yield from urls
            nxt = soup.select_one('a[rel="next"], link[rel="next"]')
            if not nxt or not nxt.get("href"):
                return
            page_url = urljoin(page_url, nxt["href"])

    # ------------------------------------------------------------------ #
    def _scrape_detail(self, detail_url: str) -> dict | None:
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        store = self._parse_jsonld(soup)
        h1 = soup.select_one("h1.topTitle") or soup.find("h1")
        kana = ""
        if h1:
            k = h1.select_one("span.topTitleKana")
            if k:
                kana = k.get_text(strip=True)
        name = (store.get("name") or "").strip()
        if not name and h1:
            name = "".join(h1.find_all(string=True, recursive=False)).strip()
        if not name:
            return None

        data: dict = {Schema.NAME: name, Schema.URL: detail_url}
        if kana:
            data[Schema.NAME_KANA] = kana
        data["spot_code"] = _DETAIL_RE.search(detail_url).group(2)

        # 住所系（JSON-LD）
        addr = store.get("address") or {}
        if isinstance(addr, dict):
            if addr.get("postalCode"):
                data[Schema.POST_CODE] = str(addr["postalCode"]).strip()
            region = (addr.get("addressRegion") or "").strip()
            locality = (addr.get("addressLocality") or "").strip()
            street = (addr.get("streetAddress") or "").strip()
            if region:
                data[Schema.PREF] = region
            if locality:
                data["city"] = locality
            if region and street.startswith(region):
                street = street[len(region):].strip()
            if street:
                data[Schema.ADDR] = street

        info = self._parse_info_dl(soup)

        # 住所フォールバック（dl の「住所」）
        if Schema.ADDR not in data and info.get("住所"):
            full = info["住所"]
            pm = _PREF_RE.match(full)
            if pm:
                data.setdefault(Schema.PREF, pm.group(1))
                full = full[pm.end():]
            data[Schema.ADDR] = full.strip()

        tel = (store.get("telephone") or "").strip()
        if not tel and info.get("TEL"):
            m = _TEL_RE.search(info["TEL"])
            tel = m.group(0) if m else ""
        if tel:
            data[Schema.TEL] = tel

        if info.get("FAX"):
            m = _TEL_RE.search(info["FAX"])
            if m:
                data["fax"] = m.group(0)
        if info.get("営業時間"):
            data[Schema.TIME] = info["営業時間"]
        if info.get("定休日"):
            data[Schema.HOLIDAY] = info["定休日"]
        if info.get("駐車場"):
            data["parking"] = info["駐車場"]
        if info.get("支払方法"):
            data[Schema.PAYMENTS] = info["支払方法"]

        hp = self._info_link(soup, "公式HP")
        if hp:
            data[Schema.HP] = hp

        for href in self._info_links(soup, "SNS"):
            low = href.lower()
            if "instagram.com" in low:
                data.setdefault(Schema.INSTA, href)
            elif "twitter.com" in low or "//x.com" in low:
                data.setdefault(Schema.X, href)
            elif "facebook.com" in low:
                data.setdefault(Schema.FB, href)
            elif "line.me" in low or "lin.ee" in low:
                data.setdefault(Schema.LINE, href)
            elif "tiktok.com" in low:
                data.setdefault(Schema.TIKTOK, href)

        geo = store.get("geo") or {}
        if isinstance(geo, dict):
            if geo.get("latitude"):
                data["latitude"] = str(geo["latitude"]).strip()
            if geo.get("longitude"):
                data["longitude"] = str(geo["longitude"]).strip()

        top_area = soup.select_one("p.topArea")
        if top_area:
            t = top_area.get_text(strip=True)
            if "｜" in t:
                t = t.split("｜", 1)[1].strip()
            if t:
                data["area"] = t

        return data

    # ------------------------------------------------------------------ #
    @staticmethod
    def _info_dl(soup):
        for dl in soup.select("div.infoWrap dl"):
            if dl.find("dt", string=re.compile("住所")):
                return dl
        for dl in soup.find_all("dl"):
            if dl.find("dt", string=re.compile("住所")):
                return dl
        return None

    @classmethod
    def _parse_info_dl(cls, soup) -> dict:
        dl = cls._info_dl(soup)
        out: dict = {}
        if dl is None:
            return out
        for dt in dl.find_all("dt"):
            dd = dt.find_next_sibling("dd")
            if dd is None:
                continue
            label = dt.get_text(strip=True)
            val = re.sub(r"\s+", " ", dd.get_text(" ", strip=True)).strip()
            if label and label not in out:
                out[label] = val
        return out

    @classmethod
    def _info_links(cls, soup, label: str) -> list[str]:
        dl = cls._info_dl(soup)
        if dl is None:
            return []
        for dt in dl.find_all("dt"):
            if dt.get_text(strip=True) == label:
                dd = dt.find_next_sibling("dd")
                if dd is None:
                    return []
                return [a["href"].strip() for a in dd.find_all("a", href=True)
                        if a["href"].strip().startswith("http")]
        return []

    @classmethod
    def _info_link(cls, soup, label: str) -> str:
        for href in cls._info_links(soup, label):
            if "tabiiro.jp" not in href:
                return href
        return ""

    @staticmethod
    def _parse_jsonld(soup) -> dict:
        """schema.org Store（address を持つオブジェクト）を返す（制御文字に寛容）。"""
        for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
            raw = script.string or script.get_text()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except (ValueError, TypeError):
                try:
                    obj = json.loads(re.sub(r"[\x00-\x1f]+", " ", raw))
                except (ValueError, TypeError):
                    continue
            for c in (obj if isinstance(obj, list) else [obj]):
                if isinstance(c, dict) and c.get("address"):
                    return c
        return {}


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Tabiiro4Scraper()
    scraper.execute("https://tabiiro.jp/shopping/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
