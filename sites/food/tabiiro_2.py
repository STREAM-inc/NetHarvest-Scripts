"""
旅色（グルメ） — tabiiro.jp/gourmet

取得対象:
    - 全国の旅色グルメ掲載店舗の基本情報
    - 名称 / 郵便番号 / 都道府県 / 住所 / TEL / 公式HP / ジャンル / 営業時間 / 定休日 /
      支払方法 / Instagram / Facebook / 掲載ページURL
    - EXTRA: 店舗コード・市区町村・エリア・平均予算・席数・駐車場・緯度経度・旅色ラベル

取得フロー（既存の旅色(宿) scripts/sites/leisure/tabiiro.py を流用）:
    1. 引数 url（/gourmet/）のページから地域・都道府県一覧ページ
       （/gourmet/{region}/{pref}/、/gourmet/hokkaido/、/gourmet/okinawa/、/gourmet/izuhakone/）
       のリンクを導出する。
       ※ 一覧は 1 ページに全件が載り ?p=N のページ送りは効かない（?p=2 は 1 ページ目と同一）。
         伊豆・箱根は静岡/神奈川と重複するため店舗 URL で dedupe する。
    2. 各詳細ページ（/gourmet/s/{code}-{slug}/）を 1 件ずつ取得して即 yield（Pattern B）。
       - 名称/TEL/住所/郵便番号/市区町村/ジャンル/緯度経度/エリアは JSON-LD
         （schema.org Restaurant ＋ BreadcrumbList）から抽出。
       - 営業時間/定休日/公式HP/SNS/支払方法/平均予算/席数/駐車場は店舗情報欄から抽出。
         テンプレートは 2 系統:
           標準型  : li.icn_xxx（h5 ラベル ＋ 値）
           認定店型: dl の dt ラベル ＋ 後続 dd 値（div.data_infoWrap）

有料掲載表示について（備考対応）:
    - 詳細ページに「PR」「広告」「有料掲載」等の明示表示は存在しない（3 件以上を確認）。
      よって「有料掲載フラグ」は作らない（推測で付けない）。
    - ページ <title> に「旅色認定店」と表示される店舗があるため、表示そのものを
      tabiiro_label 列に記録する（有料かどうかの判断は含めない）。

著作権配慮:
    - 店舗紹介文（JSON-LD description / meta description）・こだわり・メニュー説明・
      お知らせ・特集記事などの自由記述プロースは取得しない（単語・短い構造化値のみ）。

実行方法:
    python scripts/sites/food/tabiiro_2.py
    docker compose exec worker python /app/bin/run_flow.py --site-id tabiiro_2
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

# 店舗詳細 URL: /gourmet/s/{code}-{slug}/
_DETAIL_RE = re.compile(r"(/gourmet/s/(\d+)-[^/?#]+/)")
# 地域・都道府県一覧: /gourmet/{region}/ または /gourmet/{region}/{pref}/
_AREA_RE = re.compile(r"^/gourmet/([a-z]+)/(?:([a-z]+)/)?$")
# 一覧ではない /gourmet/ 直下のセクション
_NON_AREA = {"article", "ranking", "recommend", "selection", "theme", "s", "search"}
# 都道府県の先頭マッチ（住所からの分離用）
_PREF_RE = re.compile(r"(北海道|東京都|(?:大阪|京都)府|.{2,3}?県)")
_TEL_RE = re.compile(r"0\d{1,4}-?\d{1,4}-?\d{3,4}")


class Tabiiro2Scraper(StaticCrawler):
    """旅色（グルメ）スクレイパー"""

    DELAY = 1.5  # 低負荷
    EXTRA_COLUMNS = [
        "shop_code",     # 店舗コード（URL 内の数字）
        "city",          # 市区町村（JSON-LD addressLocality）
        "area",          # サイト定義エリア（パンくずの店舗直前）
        "budget",        # 平均予算
        "seats",         # 席数
        "parking",       # 駐車場
        "latitude",      # 緯度
        "longitude",     # 経度
        "tabiiro_label", # ページに表示された旅色ラベル（例: 旅色認定店）。有料判定ではない
    ]

    # エリア限定が必要なときに都道府県名を入れる（例: ["東京都"]）。空なら全件。
    AREA_PREFIXES: list[str] = []

    def parse(self, url: str) -> Generator[dict, None, None]:
        top = self.get_soup(url)
        if top is None:
            raise RuntimeError(f"トップページ取得失敗: {url}")

        list_urls = self._extract_area_urls(top, url)
        if not list_urls:
            # 引数 url 自体が一覧ページの場合
            list_urls = [url]
        self.logger.info("一覧ページ %d 件", len(list_urls))

        seen: set[str] = set()
        for list_url in list_urls:
            soup = top if list_url == url else self.get_soup(list_url)
            if soup is None:
                self.logger.warning("一覧ページ取得失敗（スキップ）: %s", list_url)
                continue
            detail_urls = self._extract_detail_urls(soup, url)
            self.logger.info("%s: 店舗 %d 件", list_url, len(detail_urls))

            for detail_url in detail_urls:
                if detail_url in seen:
                    continue
                seen.add(detail_url)
                try:
                    item = self._scrape_detail(detail_url)
                except Exception as e:  # noqa: BLE001 — 個別店舗のエラーは記録して継続
                    self.logger.warning("詳細ページ処理に失敗: %s — %s", detail_url, e)
                    continue
                if item:
                    yield item

    # ------------------------------------------------------------------ #
    # 一覧
    # ------------------------------------------------------------------ #
    @staticmethod
    def _extract_area_urls(soup, base_url: str) -> list[str]:
        host = urlparse(base_url).netloc
        urls: list[str] = []
        seen: set[str] = set()
        for a in soup.find_all("a", href=True):
            abs_url = urljoin(base_url, a["href"].strip())
            p = urlparse(abs_url)
            if p.netloc != host or p.query:
                continue
            m = _AREA_RE.match(p.path)
            if not m or m.group(1) in _NON_AREA:
                continue
            canonical = f"{p.scheme}://{p.netloc}{p.path}"
            if canonical not in seen:
                seen.add(canonical)
                urls.append(canonical)
        # 都道府県ページが存在する地方ページ（/gourmet/kantou/ 等）は配下と重複するので除外
        pref_regions = {
            _AREA_RE.match(urlparse(u).path).group(1)
            for u in urls
            if _AREA_RE.match(urlparse(u).path).group(2)
        }
        return [
            u for u in urls
            if _AREA_RE.match(urlparse(u).path).group(2)
            or _AREA_RE.match(urlparse(u).path).group(1) not in pref_regions
        ]

    @staticmethod
    def _extract_detail_urls(soup, base_url: str) -> list[str]:
        host = urlparse(base_url).netloc
        urls: list[str] = []
        seen: set[str] = set()
        for a in soup.find_all("a", href=True):
            abs_url = urljoin(base_url, a["href"].strip())
            p = urlparse(abs_url)
            if p.netloc != host:
                continue
            m = _DETAIL_RE.search(p.path)
            if not m:
                continue
            canonical = f"{p.scheme}://{p.netloc}{m.group(1)}"
            if canonical not in seen:
                seen.add(canonical)
                urls.append(canonical)
        return urls

    # ------------------------------------------------------------------ #
    # 詳細
    # ------------------------------------------------------------------ #
    def _scrape_detail(self, detail_url: str) -> dict | None:
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        shop, breadcrumb = self._parse_jsonld(soup)
        info = self._extract_info(soup)

        name = (shop.get("name") or "").strip()
        if not name:
            h1 = soup.select_one("h1.spotName, h1")
            name = h1.get_text(strip=True) if h1 else ""
        if not name:
            return None

        data: dict = {Schema.NAME: name, Schema.URL: detail_url}

        m = _DETAIL_RE.search(detail_url)
        if m:
            data["shop_code"] = m.group(2)

        # 住所・郵便番号・都道府県・市区町村
        addr = shop.get("address") or {}
        street = ""
        region = ""
        if isinstance(addr, dict):
            if addr.get("postalCode"):
                data[Schema.POST_CODE] = str(addr["postalCode"]).strip()
            region = (addr.get("addressRegion") or "").strip()
            if addr.get("addressLocality"):
                data["city"] = str(addr["addressLocality"]).strip()
            street = (addr.get("streetAddress") or "").strip()
        full_addr = info.get("住所") or street
        pm = _PREF_RE.match(full_addr) if full_addr else None
        if region:
            data[Schema.PREF] = region
        elif pm:
            data[Schema.PREF] = pm.group(1)
        pref = data.get(Schema.PREF, "")
        if full_addr:
            if pref and full_addr.startswith(pref):
                full_addr = full_addr[len(pref):].strip()
            data[Schema.ADDR] = full_addr

        # TEL
        tel = (shop.get("telephone") or "").strip()
        if not tel:
            tm = _TEL_RE.search(info.get("TEL", ""))
            tel = tm.group(0) if tm else ""
        if tel:
            data[Schema.TEL] = tel

        # ジャンル（JSON-LD servesCuisine: 文字列「、」区切り or 配列）
        cuisine = shop.get("servesCuisine")
        if isinstance(cuisine, list):
            genres = [str(c).strip() for c in cuisine]
        elif cuisine:
            genres = [c.strip() for c in re.split(r"[、,]", str(cuisine))]
        else:
            genres = [g.strip() for g in re.split(r"[、,/]", info.get("グルメジャンル", ""))]
        genres = [g for g in dict.fromkeys(genres) if g]
        if genres:
            data[Schema.CAT_SITE] = " / ".join(genres)

        # 営業時間・定休日・支払方法・予算・席数・駐車場
        if info.get("営業時間"):
            data[Schema.TIME] = info["営業時間"]
        if info.get("定休日"):
            data[Schema.HOLIDAY] = info["定休日"]
        if info.get("支払方法"):
            data[Schema.PAYMENTS] = info["支払方法"]
        budget = info.get("平均予算") or str(shop.get("priceRange") or "").strip()
        if budget:
            data["budget"] = re.sub(r"\s+", " ", budget)
        if info.get("席数"):
            data["seats"] = info["席数"]
        if info.get("駐車場"):
            data["parking"] = info["駐車場"]

        # 公式 HP / SNS
        hp = self._extract_hp(soup)
        if hp:
            data[Schema.HP] = hp
        for a in soup.find_all("a", href=True):
            href = a["href"].strip()
            low = href.lower()
            if "tabiiro" in low:
                continue  # サイト運営者の SNS は除外
            if "instagram.com" in low and Schema.INSTA not in data:
                data[Schema.INSTA] = href
            elif "facebook.com" in low and "sharer" not in low and Schema.FB not in data:
                data[Schema.FB] = href

        # 緯度経度
        geo = shop.get("geo") or {}
        if isinstance(geo, dict):
            if geo.get("latitude") not in (None, ""):
                data["latitude"] = str(geo["latitude"]).strip()
            if geo.get("longitude") not in (None, ""):
                data["longitude"] = str(geo["longitude"]).strip()

        # エリア（パンくずの店舗直前）
        if len(breadcrumb) >= 2:
            area = breadcrumb[-2].replace("のおすすめのグルメ・飲食店", "").strip()
            if area:
                data["area"] = area

        # 旅色ラベル（<title> の表示のみ。推測で付けない）
        title = soup.title.get_text(strip=True) if soup.title else ""
        if "旅色認定店" in title:
            data["tabiiro_label"] = "旅色認定店"

        if self.AREA_PREFIXES and data.get(Schema.PREF, "") not in self.AREA_PREFIXES:
            return None
        return data

    # ------------------------------------------------------------------ #
    # ヘルパー
    # ------------------------------------------------------------------ #
    @staticmethod
    def _parse_jsonld(soup) -> tuple[dict, list[str]]:
        """schema.org Restaurant と BreadcrumbList(name 配列) を返す（制御文字に寛容）。"""
        shop: dict = {}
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
                if t in ("Restaurant", "FoodEstablishment", "CafeOrCoffeeShop", "LocalBusiness") and not shop:
                    shop = c
                elif t == "BreadcrumbList" and not breadcrumb:
                    try:
                        breadcrumb = [el["item"]["name"] for el in c.get("itemListElement", [])]
                    except (KeyError, TypeError):
                        pass
        return shop, breadcrumb

    @staticmethod
    def _clean(text: str) -> str:
        text = text.replace("旅色を見たとお伝えいただくとスムーズです。", "")
        text = text.replace("地図を見る", "")
        return re.sub(r"\s+", " ", text).strip()

    @classmethod
    def _extract_info(cls, soup) -> dict[str, str]:
        """店舗情報欄のラベル→値（2 テンプレート対応、先勝ち）。"""
        info: dict[str, str] = {}

        # 標準型: li.icn_xxx > h5(ラベル) + 値
        for li in soup.find_all("li", class_=re.compile(r"^icn_")):
            # 住所欄に入れ子の「地図を見る」「アクセス」ブロックを除去（住所への混入防止）
            for sub in li.select(".map_access, .access"):
                sub.decompose()
            h = li.find(["h5", "h4", "dt", "span"])
            if not h:
                continue
            label = h.get_text(strip=True)
            if not label or label in info:
                continue
            # アクセス等の下位ラベルが同じ li に入るので、最初のラベル直後のブロックのみ
            parts = []
            for sib in h.next_siblings:
                if getattr(sib, "name", None) in ("h5", "h4"):
                    break
                parts.append(sib.get_text(" ", strip=True) if hasattr(sib, "get_text") else str(sib))
            val = cls._clean(" ".join(parts))
            if val:
                info[label] = val

        # 認定店型: dl > dt(ラベル) + 後続 dd
        for dl in soup.find_all("dl"):
            for dt in dl.find_all("dt"):
                label = dt.get_text(strip=True)
                if not label or label in info:
                    continue
                vals = []
                for sib in dt.find_next_siblings():
                    if sib.name == "dt":
                        break
                    if sib.name == "dd":
                        vals.append(sib.get_text(" ", strip=True))
                val = cls._clean(" ".join(v for v in vals if v))
                if val:
                    info[label] = val

        # エリア/グルメジャンル表（標準型）
        for tr in soup.find_all("tr"):
            th, td = tr.find("th"), tr.find("td")
            if th and td:
                label = th.get_text(strip=True)
                if label and label not in info:
                    info[label] = cls._clean(td.get_text(" ", strip=True))
        return info

    @staticmethod
    def _extract_hp(soup) -> str:
        for a in soup.find_all("a", href=True):
            text = a.get_text(strip=True)
            if text in ("公式HPを見る", "公式ホームページを見る", "公式HP"):
                href = a["href"].strip()
                if href.startswith("http") and "tabiiro" not in href:
                    return href
        li = soup.find("li", class_="icn_home")
        if li:
            a = li.find("a", href=True)
            if a and a["href"].startswith("http") and "tabiiro" not in a["href"]:
                return a["href"].strip()
        return ""


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Tabiiro2Scraper()
    scraper.execute("https://tabiiro.jp/gourmet/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
