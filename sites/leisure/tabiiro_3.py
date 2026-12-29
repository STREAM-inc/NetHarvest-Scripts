"""
旅色（観光・レジャースポット） — tabiiro.jp/leisure/

取得対象:
    - 全国の観光・レジャースポット掲載施設の基本情報
    - 名称 / TEL / 住所 / 都道府県 / 郵便番号 / ジャンル / 営業時間 / 定休日 / HP /
      掲載ページURL / SNS（Instagram・X・Facebook・LINE）
    - EXTRA: スポットコード・市区町村・サイト定義サブエリア・FAX・駐車場・緯度経度・
             関連キーワード（section#hashtags のタグ＝単語のみ）

取得フロー（既存 旅色(宿) tabiiro.py を流用）:
    1. ジャンル一覧 /leisure/all/{genre}/（10ジャンル。リンクは引数 url のトップから導出）を取得し、
       地図ポップアップ（#popMap ul.facilityList > li#search-{id}）から
       施設ID → ジャンル名（複数可）の対応表を作る。
       ※ 一覧本体（ul.resultList）は /api/search（robots.txt で Disallow）による Ajax 描画のため使わない。
         地図ポップアップには条件に合う全施設が静的 HTML で載っている。
    2. 地域・都道府県一覧（/leisure/{region}/ , /leisure/{region}/{pref}/。トップのリンクから導出）を
       1 ページずつ取得し、同じく地図ポップアップから詳細 URL ( /leisure/s/{id}-{slug}/ ) を列挙する。
       ジャンル未設定の施設もここで拾える（ジャンル一覧の和集合 813 件 < 都道府県一覧の合計）。
       ページ送りは無い（?p=2 は 1 ページ目と同一）。
    3. 各詳細ページを 1 件ずつ取得して即 yield（Pattern B）。
       - 名称/TEL/郵便番号/都道府県/市区町村/住所/緯度経度/サブエリア: JSON-LD
         （TouristAttraction ＋ BreadcrumbList）
       - 公式HP/営業時間/定休日/FAX/駐車場/SNS: div.infoWrap 内 dl の dt/dd

備考対応:
    - 有料掲載を示す表示: 詳細ページ・一覧に施設単位の「PR」「広告」等の表示は確認できなかった
      （フッターの「自治体向けPRサービス」等のサイト共通リンクのみ）。推測で付けないため項目化しない。
    - 文章の丸ごと取得は禁止: 施設紹介文・JSON-LD description・アクセス・料金（長文になりうる）は取得しない。
      関連キーワードは単語タグのみ。
    - 低負荷: DELAY=2.0 秒、逐次取得。

実行方法:
    python scripts/sites/leisure/tabiiro_3.py
    docker compose exec worker python /app/bin/run_flow.py --site-id tabiiro_3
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

# 詳細 URL: /leisure/s/{id}-{slug}/
_DETAIL_RE = re.compile(r"(/leisure/s/(\d+)-[^/?#]+/)")
# ジャンル一覧: /leisure/all/{genre}/
_GENRE_RE = re.compile(r"^/leisure/all/([a-z_]+)/$")
# 地域・都道府県一覧: /leisure/{region}/ or /leisure/{region}/{pref}/
_AREA_RE = re.compile(r"^/leisure/[a-z]+/(?:[a-z]+/)?$")
_AREA_EXCLUDE = re.compile(r"^/leisure/(?:all|theme|ranking|s|hashtag|new)/")
_PREF_RE = re.compile(r"(北海道|東京都|(?:大阪|京都)府|.{2,3}?県)")
_TEL_RE = re.compile(r"0\d{1,4}-\d{1,4}-\d{3,4}|0\d{9,10}")


class Tabiiro3Scraper(StaticCrawler):
    """旅色（観光・レジャースポット）スクレイパー"""

    DELAY = 2.0
    EXTRA_COLUMNS = [
        "spot_code",          # スポットコード（URL 内の数字）
        "city",               # 市区町村（JSON-LD addressLocality）
        "area",               # サイト定義サブエリア（パンくず）
        "fax",                # FAX
        "parking",            # 駐車場
        "latitude",           # 緯度
        "longitude",          # 経度
        "related_keywords",   # 関連キーワード（section#hashtags の単語タグを「 / 」連結）
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        top = self.get_soup(url)
        if top is None:
            raise RuntimeError(f"トップページ取得失敗: {url}")

        genre_urls, area_urls = self._extract_list_urls(top, url)
        self.logger.info("ジャンル %d / エリア %d ページ", len(genre_urls), len(area_urls))

        # 1. ジャンル対応表（施設ID → [ジャンル名]）
        genres: dict[str, list[str]] = {}
        for gname, gurl in genre_urls:
            soup = self.get_soup(gurl)
            if soup is None:
                self.logger.warning("ジャンル一覧取得失敗: %s", gurl)
                continue
            for detail_url in self._extract_detail_urls(soup, url):
                sid = _DETAIL_RE.search(detail_url).group(2)
                lst = genres.setdefault(sid, [])
                if gname not in lst:
                    lst.append(gname)

        # 2. エリア一覧 → 3. 詳細（取得即 yield）
        seen: set[str] = set()
        for area_url in area_urls:
            soup = self.get_soup(area_url)
            if soup is None:
                self.logger.warning("エリア一覧取得失敗（スキップ）: %s", area_url)
                continue
            detail_urls = self._extract_detail_urls(soup, url)
            self.logger.info("%s: %d 件", area_url, len(detail_urls))
            for detail_url in detail_urls:
                if detail_url in seen:
                    continue
                seen.add(detail_url)
                try:
                    item = self._scrape_detail(detail_url, genres)
                except Exception as e:  # noqa: BLE001 — 個別アイテムは継続
                    self.logger.warning("詳細ページ処理に失敗: %s — %s", detail_url, e)
                    continue
                if item:
                    yield item

    # ------------------------------------------------------------------ #
    def _extract_list_urls(self, soup, base_url: str):
        genre_urls: list[tuple[str, str]] = []
        area_urls: list[str] = []
        for a in soup.find_all("a", href=True):
            path = urlparse(urljoin(base_url, a["href"])).path
            gm = _GENRE_RE.match(path)
            if gm:
                full = urljoin(base_url, path)
                name = a.get_text(strip=True)
                if name and full not in [u for _, u in genre_urls]:
                    genre_urls.append((name, full))
                continue
            if _AREA_RE.match(path) and not _AREA_EXCLUDE.match(path):
                full = urljoin(base_url, path)
                if full not in area_urls:
                    area_urls.append(full)
        return genre_urls, area_urls

    @staticmethod
    def _extract_detail_urls(soup, base_url: str) -> list[str]:
        urls: list[str] = []
        for li in soup.select("#popMap ul.facilityList > li"):
            a = li.find("a", href=_DETAIL_RE)
            if not a:
                continue
            u = urljoin(base_url, _DETAIL_RE.search(a["href"]).group(1))
            if u not in urls:
                urls.append(u)
        return urls

    # ------------------------------------------------------------------ #
    def _scrape_detail(self, detail_url: str, genres: dict) -> dict | None:
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        spot, breadcrumb = self._parse_jsonld(soup)
        name = (spot.get("name") or "").strip()
        if not name:
            h1 = soup.find("h1")
            name = h1.get_text(strip=True) if h1 else ""
        if not name:
            return None

        data: dict = {Schema.NAME: name, Schema.URL: detail_url}
        sid = _DETAIL_RE.search(detail_url).group(2)
        data["spot_code"] = sid
        if genres.get(sid):
            data[Schema.CAT_SITE] = " / ".join(genres[sid])

        # 住所系（JSON-LD）
        addr = spot.get("address") or {}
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
            if street.startswith(region) and region:
                street = street[len(region):].strip()
            if locality and not street.startswith(locality):
                street = locality + street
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

        tel = (spot.get("telephone") or "").strip()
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

        geo = spot.get("geo") or {}
        if isinstance(geo, dict):
            if geo.get("latitude"):
                data["latitude"] = str(geo["latitude"]).strip()
            if geo.get("longitude"):
                data["longitude"] = str(geo["longitude"]).strip()

        if breadcrumb and len(breadcrumb) >= 2:
            area = breadcrumb[-2].replace("のおすすめの観光・レジャースポット", "").strip()
            if area:
                data["area"] = area

        kws: list[str] = []
        for a in soup.select("section#hashtags a[href]"):
            t = a.get_text(strip=True)
            if t and t not in kws:
                kws.append(t)
        if kws:
            data["related_keywords"] = " / ".join(kws)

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
    def _parse_jsonld(soup) -> tuple[dict, list[str]]:
        """schema.org TouristAttraction 等と BreadcrumbList(name 配列) を返す（制御文字に寛容）。"""
        spot: dict = {}
        breadcrumb: list[str] = []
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
                if not isinstance(c, dict):
                    continue
                t = c.get("@type")
                if t == "BreadcrumbList":
                    if not breadcrumb:
                        try:
                            breadcrumb = [el["item"]["name"] for el in c.get("itemListElement", [])]
                        except (KeyError, TypeError):
                            pass
                elif not spot and c.get("address"):
                    spot = c
        return spot, breadcrumb


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Tabiiro3Scraper()
    scraper.execute("https://tabiiro.jp/leisure/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
