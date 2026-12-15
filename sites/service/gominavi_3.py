"""
ゴミナビ! (gominavi_3) — 不用品・粗大ゴミ回収業者 (近畿 6 府県) スクレイパー

対象サイト: https://gominavi.com/area_top.php?c=1

取得対象:
    - 「不用品・粗大ゴミ回収」(c=1) のエリア一覧
      (area.php?c=1&baa3=<サイト独自の府県コード>&page=N) を
      滋賀(44)・京都(45)・大阪(11)・兵庫(46)・奈良(47)・和歌山(48) の 6 府県分、最終ページまで巡回。
    - 各業者について
        * 企業情報ページ shop_company.php (dl.about-list): 名称 / 住所 / 電話番号 / URL(HP)
        * 料金とサービス shop_service.php: サービス対応表 (div.trader-service-correspondence) の
          「対応」項目 (対応サービス) /
          #area セクション (対応エリア)
      を取得する。

注意:
    - 府県コード (baa3) は JIS コードではなくサイト独自採番。
    - c は parse() の引数 url のクエリ (c=1) から取得する。
    - 一覧 page=N は AJAX 用の断片 HTML を返し、範囲外ページは 0 件。0 件で巡回終了。
    - 対応サービスは 9 項目固定の対応表 (不用品・粗大ゴミ回収対応 / 無料廃品回収OK / 訪問回収OK /
      フルサービス / オンライン見積 / 買取のみで無料訪問 / ハウスクリーニング / 便利屋サービス / 引越し)
      のうち「対応」のものを " / " 区切りで出力する。切り詰め表示 (…) のラベルは正式名称に復元。
    - 対応エリアは自由記述だが、備考で取得が明示指示されているため空白を正規化して出力する。
      回収料金の説明文・回収の流れ・店舗紹介・口コミ本文は自由記述のため取得しない。
    - 利用規約 (rule.php) にスクレイピング/クローリングを明示的に禁止する条項は無い。

実行方法:
    python scripts/sites/service/gominavi_3.py
    docker compose exec worker python /app/bin/run_flow.py --site-id gominavi_3
"""

import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import parse_qs, urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema


# 巡回対象府県 → サイト独自の府県コード (baa3)
_TARGET_PREFS = {
    "滋賀県": 44,
    "京都府": 45,
    "大阪府": 11,
    "兵庫県": 46,
    "奈良県": 47,
    "和歌山県": 48,
}

_MAX_PAGES = 200  # 安全上限 (大阪 226 件 = 23 ページ程度)

_PREF_PATTERN = re.compile(
    r"^\s*(北海道|東京都|大阪府|京都府|"
    r"青森県|岩手県|宮城県|秋田県|山形県|福島県|"
    r"茨城県|栃木県|群馬県|埼玉県|千葉県|神奈川県|"
    r"新潟県|富山県|石川県|福井県|山梨県|長野県|"
    r"岐阜県|静岡県|愛知県|三重県|"
    r"滋賀県|兵庫県|奈良県|和歌山県|"
    r"鳥取県|島根県|岡山県|広島県|山口県|"
    r"徳島県|香川県|愛媛県|高知県|"
    r"福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)
_SHID_PATTERN = re.compile(r"shid=(\d+)")

_COL_SERVICE = "対応サービス"

# 対応サービス欄の正式名称 (サイト上は長いラベルが「...」で切り詰め表示される)
_SERVICE_FULL_NAMES = (
    "不用品・粗大ゴミ回収対応",
    "フルサービス（搬出・梱包・積込・分別）",
)
_COL_AREA = "対応エリア"


class Gominavi3Scraper(StaticCrawler):
    """ゴミナビ! 不用品・粗大ゴミ回収業者スクレイパー (滋賀・京都・大阪・兵庫・奈良・和歌山)"""

    DELAY = 1.0
    EXTRA_COLUMNS = [_COL_SERVICE, _COL_AREA]

    def parse(self, url: str) -> Generator[dict, None, None]:
        qs = parse_qs(urlparse(url).query)
        cat = (qs.get("c") or ["1"])[0]
        area_url = urljoin(url, "area.php")
        seen: set[str] = set()

        for pref_name, pref_code in _TARGET_PREFS.items():
            for page in range(1, _MAX_PAGES + 1):
                list_url = f"{area_url}?c={cat}&baa3={pref_code}&page={page}"
                soup = self.get_soup(list_url)
                if soup is None:
                    break
                cards = soup.select("section.area-trader-item.includeItem")
                if not cards:
                    break

                for card in cards:
                    link = card.select_one("h3.area-trader-detail-title a[href*='shop_top']")
                    if not link:
                        continue
                    m = _SHID_PATTERN.search(link.get("href", ""))
                    if not m or m.group(1) in seen:
                        continue
                    shid = m.group(1)
                    seen.add(shid)

                    # カード見出し「名称（滋賀県米原市）」= 所在地 (住所欠落時の都道府県補完用)
                    title_text = link.parent.get_text(" ", strip=True)
                    loc = re.search(r"（([^（）]+)）\s*$", title_text)
                    card_loc = loc.group(1) if loc else ""

                    detail_url = urljoin(list_url, link["href"])
                    item = self._parse_detail(
                        list_url, detail_url, cat, shid, link.get_text(strip=True), card_loc, pref_name
                    )
                    if item:
                        yield item

    @staticmethod
    def _split_pref(text: str) -> str:
        m = _PREF_PATTERN.match(text or "")
        return m.group(1) if m else ""

    def _parse_detail(
        self,
        base_url: str,
        detail_url: str,
        cat: str,
        shid: str,
        card_name: str,
        card_loc: str,
        list_pref: str,
    ) -> dict | None:
        company_url = urljoin(base_url, f"shop_company.php?c={cat}&shid={shid}")
        soup = self.get_soup(company_url)

        info: dict[str, str] = {}
        hp = ""
        if soup is not None:
            for dl in soup.select("dl.about-list"):
                for dt in dl.find_all("dt"):
                    dd = dt.find_next_sibling("dd")
                    if dd is None:
                        continue
                    label = dt.get_text(strip=True)
                    if label == "URL":
                        a = dd.find("a", href=re.compile(r"^https?://"))
                        hp = (a["href"] if a else dd.get_text(strip=True)).strip()
                        continue
                    info.setdefault(label, re.sub(r"\s+", " ", dd.get_text(" ", strip=True)))

        name = info.get("店舗名") or info.get("会社名") or card_name
        if not name:
            return None

        address = info.get("住所", "")
        pref = self._split_pref(address) or self._split_pref(card_loc) or list_pref

        tel = ""
        mt = re.search(r"0\d{1,4}-?\d{1,4}-?\d{3,4}", info.get("電話番号", ""))
        if mt:
            tel = mt.group(0)

        services, area = self._parse_service(urljoin(base_url, f"shop_service.php?c={cat}&shid={shid}"))

        return {
            Schema.URL: detail_url,
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.ADDR: address,
            Schema.TEL: tel,
            Schema.HP: hp,
            _COL_SERVICE: services,
            _COL_AREA: area,
        }

    def _parse_service(self, service_url: str) -> tuple[str, str]:
        soup = self.get_soup(service_url)
        if soup is None:
            return "", ""

        # div.trader-service-correspondence の dl (dt=サービス名 / dd.picto-true=対応) のうち対応のみ
        services = []
        for dl in soup.select(".trader-service-correspondence dl"):
            dt, dd = dl.find("dt"), dl.find("dd")
            if not dt or not dd or "picto-true" not in (dd.get("class") or []):
                continue
            label = dt.get_text(strip=True)
            # サイト側で末尾が「...」に切り詰められているラベルを正式名称に戻す
            for full in _SERVICE_FULL_NAMES:
                if label.endswith("...") and full.startswith(label[:-3]):
                    label = full
                    break
            if label:
                services.append(label)

        area = ""
        area_sec = soup.select_one("section#area")
        if area_sec:
            body = area_sec.select_one("p") or area_sec
            area = re.sub(r"\s+", " ", body.get_text(" ", strip=True)).strip()

        return " / ".join(dict.fromkeys(services)), area


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = Gominavi3Scraper()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://gominavi.com/area_top.php?c=1")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
