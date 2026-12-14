"""
マピオン電話帳 「興信所・探偵事務所」 (mapion_3) — 全国 47 都道府県スクレイパー

対象サイト: https://www.mapion.co.jp/phonebook/M10037/

既存サイト mapion (関西3府県) / mapion_2 (関東甲信越東海+滋賀 15 都県) と同一カテゴリ
(M10037)・同一サイト構造の全国版。取得ロジックは mapion_2 と共通で、
入口が カテゴリルート (…/M10037/) で、そこから 47 都道府県ページを辿る点だけが異なる。

利用規約の確認結果 (2026-12-14 再確認):
    https://help.mapion.co.jp/mapionterms.html 本文に「スクレイピング」「クローリング」
    「ロボット」「自動収集」の禁止条項は無い。「クロール」の一致はヘルプ共通サイドバーの
    「標準地図（スクロール）」の部分一致で誤検出。「自動」は運転中操作の注意書きのみ。

取得カラム (備考の指示どおり): 名称 / TEL / 都道府県 / 住所 / 取得URL_マピオン電話帳

サイト構造 (live 実機で確認済み):
    - カテゴリルート …/M10037/ に 47 都道府県ページ (…/M10037/{2桁}/) へのリンク
    - 府県ページ: 掲載の多い県は市区町村ページリンクのみ、少ない県は府県ページ自体が一覧
      (table.list-table) → 一覧テーブルがあれば府県ページも巡回対象
    - 一覧 table.list-table (30 件/ページ, 店舗名 + TEL)、ページ送り a.pagination-link → {N}.html
    - 詳細 …/phonebook/M{カテゴリ}/{5桁}/{spot_id}/ の table.spot-table-basic (名称/住所/電話番号)
      ※ 詳細 URL は別カテゴリ (M10022 等) や行政区コードを指すことがある → カテゴリ非限定・URL で dedupe

取得フロー:
    1. 引数 url (カテゴリルート) を取得し、都道府県ページのリンクを列挙
       (取得できない場合は urljoin(url, "01/")…"47/" を組み立てる)。
    2. 府県ページ → 一覧ページ → ページ送り → 詳細ページ の順に巡回し、詳細 1 件ごとに即 yield。

実行方法:
    python scripts/sites/service/mapion_3.py
    docker compose exec worker python /app/bin/run_flow.py --site-id mapion_3
"""

import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema


# JIS 都道府県コード → 都道府県名 (全国 47)
_PREFS = {
    f"{i:02d}": name
    for i, name in enumerate(
        [
            "北海道", "青森県", "岩手県", "宮城県", "秋田県", "山形県", "福島県",
            "茨城県", "栃木県", "群馬県", "埼玉県", "千葉県", "東京都", "神奈川県",
            "新潟県", "富山県", "石川県", "福井県", "山梨県", "長野県", "岐阜県",
            "静岡県", "愛知県", "三重県", "滋賀県", "京都府", "大阪府", "兵庫県",
            "奈良県", "和歌山県", "鳥取県", "島根県", "岡山県", "広島県", "山口県",
            "徳島県", "香川県", "愛媛県", "高知県", "福岡県", "佐賀県", "長崎県",
            "熊本県", "大分県", "宮崎県", "鹿児島県", "沖縄県",
        ],
        start=1,
    )
}

# 住所先頭から都道府県を切り出すためのパターン
# ※ `.+?[都道府県]` のような貪欲でないパターンは「京都府」を「京都」で誤マッチするため列挙する
# ※ 長い名称を先に並べる必要はない (完全な都道府県名のみを列挙しているため曖昧性は無い)
_PREF_PATTERN = re.compile(
    r"(北海道|東京都|大阪府|京都府|"
    r"青森県|岩手県|宮城県|秋田県|山形県|福島県|"
    r"茨城県|栃木県|群馬県|埼玉県|千葉県|神奈川県|"
    r"新潟県|富山県|石川県|福井県|山梨県|長野県|"
    r"岐阜県|静岡県|愛知県|三重県|"
    r"滋賀県|兵庫県|奈良県|和歌山県|"
    r"鳥取県|島根県|岡山県|広島県|山口県|"
    r"徳島県|香川県|愛媛県|高知県|"
    r"福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)

# 〒123-4567 形式の郵便番号 (住所から切り落とすために使用)
_POST_PATTERN = re.compile(r"〒?\s*\d{3}-?\d{4}")

# 電話番号らしい文字列 (一覧テーブルの TEL 列判定用)
_TEL_PATTERN = re.compile(r"[0-9][0-9\-()]{8,}")

# 一覧のページ送りリンク (…/13103/2.html) からページ番号を取り出す
_PAGE_NO_PATTERN = re.compile(r"/(\d+)\.html$")

# 詳細ページのパス: /phonebook/M{カテゴリ}/{5桁市区町村}/{spot_id}/
# ※ 一覧行の詳細 URL は巡回中カテゴリ以外 (M10022 等) を指すことがあるためカテゴリは限定しない
_DETAIL_PATH_PATTERN = re.compile(r"^/phonebook/M\d+/\d{5}/\d+/$")

# 暴走防止のページ送り上限 (1 ページ 30 件なので 100 ページ = 3,000 件)
_MAX_PAGES = 100


class Mapion3(StaticCrawler):
    """マピオン電話帳 興信所・探偵事務所 (全国 47 都道府県) スクレイパー"""

    EXTRA_COLUMNS = ["取得URL_マピオン電話帳"]

    DELAY = 1.0

    def parse(self, url: str):
        # カテゴリのルート (…/phonebook/M10037/) を引数 url から導出する
        cat_root = self._category_root(url)
        cat_path = urlparse(cat_root).path  # 例: /phonebook/M10037/

        seen_details: set[str] = set()

        for pref_code, pref_url in self._collect_pref_urls(cat_root, cat_path):
            pref_name = _PREFS.get(pref_code, "")

            for list_url in self._collect_list_urls(pref_url, cat_path):
                for page_url, soup in self._iter_list_pages(list_url):
                    for name, tel, detail_url in self._extract_rows(page_url, soup):
                        if detail_url in seen_details:
                            continue
                        seen_details.add(detail_url)

                        try:
                            item = self._build_item(detail_url, name, tel, pref_name)
                        except Exception as e:  # 個別ページの失敗は握りつぶして継続
                            self.logger.warning("詳細取得失敗 %s — %s", detail_url, e)
                            continue

                        if item:
                            yield item

    # ------------------------------------------------------------------ #
    # URL 導出
    # ------------------------------------------------------------------ #
    @staticmethod
    def _category_root(url: str) -> str:
        """引数 url (…/phonebook/M10037/) からカテゴリルート (…/phonebook/M10037/) を導出する。"""
        base = url if url.endswith("/") else url + "/"
        # 末尾が都県コード等の数字ディレクトリなら 1 階層上がカテゴリルート
        if re.search(r"/\d+/$", base):
            return base.rsplit("/", 2)[0] + "/"
        return base

    def _collect_pref_urls(self, cat_root: str, cat_path: str) -> list[tuple[str, str]]:
        """カテゴリルートから都道府県ページ (…/M10037/{2桁}/) を列挙する。"""
        found: dict[str, str] = {}
        soup = self.get_soup(cat_root)
        if soup is not None:
            pattern = re.compile(r"^" + re.escape(cat_path) + r"(\d{2})/$")
            for a in soup.select("a[href]"):
                pref_url = urljoin(cat_root, a.get("href") or "")
                m = pattern.match(urlparse(pref_url).path)
                if m and m.group(1) in _PREFS and m.group(1) not in found:
                    found[m.group(1)] = pref_url
        if not found:
            self.logger.warning("都道府県リンクを取得できないため 01〜47 を組み立てます: %s", cat_root)
            found = {code: urljoin(cat_root, f"{code}/") for code in _PREFS}
        self.logger.info("都道府県ページ %d 件", len(found))
        return sorted(found.items())

    def _collect_list_urls(self, pref_url: str, cat_path: str) -> list[str]:
        """府県ページから一覧ページ (市区町村ページ) の URL を列挙する。

        山梨県・三重県のように市区町村リンクを持たず府県ページ自体が一覧になっている
        ケースがあるため、府県ページに一覧テーブルがあれば府県ページも含める。
        """
        soup = self.get_soup(pref_url)
        if soup is None:
            self.logger.warning("府県ページ取得失敗: %s", pref_url)
            return []

        list_urls: list[str] = []
        seen: set[str] = set()

        # 府県ページ自体が一覧を持つ場合 (例: 山梨県・三重県)
        if soup.select_one("table.list-table"):
            list_urls.append(pref_url)
            seen.add(pref_url)

        # 市区町村ページ (…/M10037/{5桁コード}/) のリンク。掲載のある市区町村のみ張られる。
        city_pattern = re.compile(r"^" + re.escape(cat_path) + r"\d{5}/$")
        for a in soup.select("a[href]"):
            city_url = urljoin(pref_url, a.get("href") or "")
            if not city_pattern.match(urlparse(city_url).path):
                continue
            if city_url == pref_url or city_url in seen:
                continue
            seen.add(city_url)
            list_urls.append(city_url)

        self.logger.info("%s: 一覧ページ %d 件", pref_url, len(list_urls))
        return list_urls

    def _iter_list_pages(self, list_url: str):
        """一覧ページとそのページ送り (2.html, 3.html …) を順に取得して (URL, soup) を返す。"""
        base = list_url if list_url.endswith("/") else list_url + "/"
        base_path = urlparse(base).path
        page = 1
        max_page = 1

        while page <= max_page and page <= _MAX_PAGES:
            page_url = base if page == 1 else urljoin(base, f"{page}.html")
            soup = self.get_soup(page_url)
            if soup is None:
                return

            yield page_url, soup

            # ページ送りリンクから最大ページ番号を更新 (ウィンドウ表示に備え毎ページ確認)
            for a in soup.select("p.pagination a[href], a.pagination-link[href]"):
                href_path = urlparse(urljoin(page_url, a.get("href") or "")).path
                # 同じ一覧配下の …/{N}.html だけを対象にする
                if not href_path.startswith(base_path):
                    continue
                m = _PAGE_NO_PATTERN.search(href_path)
                if m:
                    max_page = max(max_page, int(m.group(1)))
            page += 1

    # ------------------------------------------------------------------ #
    # 抽出
    # ------------------------------------------------------------------ #
    @staticmethod
    def _extract_rows(page_url: str, soup):
        """一覧テーブルから (店舗名, TEL, 詳細ページURL) を取り出す。"""
        for table in soup.select("table.list-table"):
            for tr in table.select("tr"):
                a = tr.select_one("a[href]")
                if a is None:  # thead 等
                    continue
                detail_url = urljoin(page_url, a.get("href") or "")
                if not _DETAIL_PATH_PATTERN.match(urlparse(detail_url).path):
                    continue

                # 店舗名は th > a (title 属性にも同じ値が入る)
                name = a.get_text(strip=True) or (a.get("title") or "").strip()

                # TEL は行内の td のうち電話番号形式のもの (連番列を除く)
                tel = ""
                for td in tr.find_all("td"):
                    text = td.get_text(strip=True)
                    if _TEL_PATTERN.fullmatch(text):
                        tel = text
                        break

                yield name, tel, detail_url

    def _build_item(self, detail_url: str, list_name: str, list_tel: str, pref_name: str) -> dict | None:
        """詳細ページから住所等を取得して 1 件分の dict を組み立てる。"""
        soup = self.get_soup(detail_url)

        rows: dict[str, str] = {}
        if soup is not None:
            table = soup.select_one("table.spot-table-basic")
            if table:
                for tr in table.select("tr"):
                    th = tr.find("th")
                    td = tr.find("td")
                    if not (th and td):
                        continue
                    label = th.get_text(strip=True)
                    if label in ("", "地図", "モバイル") or label in rows:
                        continue  # 地図/モバイル欄は地図 JS を含むため取得しない
                    rows[label] = td.get_text(" ", strip=True)

        # 名称: 詳細ページ優先、無ければ一覧の店舗名
        name = rows.get("名称", "").strip() or list_name.strip()
        if not name:
            return None

        # 住所: 「〒105-0004 東京都港区新橋６丁目５−４」→ 都道府県と市区町村以降に分解
        addr_raw = rows.get("住所", "")
        addr = ""
        pref = ""
        if addr_raw:
            cleaned = _POST_PATTERN.sub("", addr_raw).strip()
            m = _PREF_PATTERN.match(cleaned)
            if m:
                pref = m.group(1)
                addr = cleaned[m.end():].strip()
            else:
                addr = cleaned

        # 都道府県が読めない場合は巡回中の都県コード由来の名称で補完する
        if not pref:
            pref = pref_name

        # 電話番号: 詳細ページ優先、無ければ一覧の TEL
        tel = rows.get("電話番号", "").strip() or list_tel.strip()

        return {
            Schema.URL: detail_url,
            Schema.NAME: name,
            Schema.TEL: tel,
            Schema.ADDR: addr,
            Schema.PREF: pref,
            "取得URL_マピオン電話帳": detail_url,
        }


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Mapion3()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    #    parse() は引数 url を唯一の起点とし、配下 URL は urljoin で派生させる。
    scraper.execute("https://www.mapion.co.jp/phonebook/M10037/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
