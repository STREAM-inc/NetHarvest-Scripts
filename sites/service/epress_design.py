# scripts/sites/service/epress_design.py
"""
EPRESS DESIGN 制作実績 — アイフラッグ(イープレス)のホームページ制作実績一覧

取得対象:
    - 制作実績の顧客名・顧客サイトURL(見本サイトURL)・所在都道府県・業種

取得フロー:
    1. 引数 url (制作実績一覧 1ページ目) から絞り込みフォーム(action=/result)の
       都道府県・業種の選択肢を読む
    2. 都道府県別の検索結果 (/result?options_siteprefecture=ID) を巡回して
       カード(詳細URL・顧客名・業種)を取得し、都道府県を紐づける。
       検索結果は最大30件で打ち切られるため、30件に達した県は業種で分割して再取得する。
    3. 詳細ページ (/designsample/...) から顧客名(h2)と顧客サイトURL(dl LINK)を取得し即 yield
    4. 最後に一覧 (url/page/N) を全ページ巡回し、都道府県未設定の実績を補完 (都道府県は空欄)

    ※ 詳細ページには都道府県・業種の表示が無い。都道府県は検索結果からのみ判定可能。
    ※ 備考に従い、顧客サイトURL(LINK)が載っている詳細ページのみ yield する (無いものはスキップ)。
    ※ 都道府県検索に出ない実績(約17件)は都道府県が空欄になる。

実行方法:
    python scripts/sites/service/epress_design.py
    docker compose exec worker python /app/bin/run_flow.py --site-id epress_design
"""

import logging
import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urlencode

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

logger = logging.getLogger(__name__)

# 検索結果の表示上限 (これに達したら業種で分割)
_RESULT_CAP = 30


class EpressDesignScraper(StaticCrawler):
    """EPRESS DESIGN 制作実績 スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = []

    # ------------------------------------------------------------------
    @staticmethod
    def _cards(soup, base_url):
        """一覧/検索結果のカード → [(detail_url, name, category)]"""
        out = []
        for a in soup.select("a.sec04_box[href]"):
            href = urljoin(base_url, a["href"])
            title = a.select_one(".works_title")
            label = a.select_one(".works_label")
            out.append((
                href,
                title.get_text(strip=True) if title else "",
                label.get_text(strip=True) if label else "",
            ))
        # BeautifulSoup が入れ子 a を分割した場合に備え、親 div 単位でも補完
        if not out:
            for wrap in soup.select(".article_list_wrap"):
                a = wrap.select_one("a[href*='/designsample/']")
                if not a:
                    continue
                title = wrap.select_one(".works_title")
                label = wrap.select_one(".works_label")
                out.append((
                    urljoin(base_url, a["href"]),
                    title.get_text(strip=True) if title else "",
                    label.get_text(strip=True) if label else "",
                ))
        return out

    @staticmethod
    def _strip_sama(name: str) -> str:
        return re.sub(r"\s*様$", "", name or "").strip()

    def _detail(self, detail_url, card_name, category, pref):
        soup = self.get_soup(detail_url)
        name = ""
        hp = ""
        if soup is not None:
            art = soup.select_one("article.article_detail") or soup
            h2 = art.select_one("h2")
            if h2:
                name = h2.get_text(strip=True)
            for dl in art.select("dl"):
                dt = dl.select_one("dt")
                if dt and "LINK" in dt.get_text(strip=True).upper():
                    a = dl.select_one("dd a[href]")
                    if a:
                        hp = a["href"].strip()
                    else:
                        dd = dl.select_one("dd")
                        txt = dd.get_text(strip=True) if dd else ""
                        hp = txt if txt.startswith("http") else ""
                    break
        if not hp:
            # 備考: 顧客サイトURLが載っている詳細ページのみ対象
            return None
        return {
            Schema.URL: detail_url,
            Schema.NAME: self._strip_sama(name or card_name),
            Schema.PREF: pref,
            Schema.CAT_SITE: category,
            Schema.HP: hp,
        }

    # ------------------------------------------------------------------
    def parse(self, url: str):
        top = self.get_soup(url)
        if top is None:
            raise RuntimeError(f"一覧ページを取得できません: {url}")

        # 総件数の概算 (最終ページ番号 × 12)
        last = 1
        for a in top.select("a[href*='/page/']"):
            m = re.search(r"/page/(\d+)", a["href"])
            if m:
                last = max(last, int(m.group(1)))
        self.total_items = last * 12

        form = top.select_one("form[action*='result']")
        seen = set()

        if form is not None:
            action = urljoin(url, form.get("action") or "/result")
            prefs = []
            for inp in form.select("input[name=options_siteprefecture]"):
                lab = form.select_one(f"label[for='{inp.get('id')}']")
                prefs.append((inp.get("value"), lab.get_text(strip=True) if lab else ""))
            cats = [inp.get("value") for inp in form.select("input[name=options_sitecat]")]

            for pref_id, pref_name in prefs:
                q = f"{action}?{urlencode({'options_siteprefecture': pref_id})}"
                soup = self.get_soup(q)
                if soup is None:
                    continue
                cards = self._cards(soup, action)
                for card in cards:
                    if card[0] not in seen:
                        seen.add(card[0])
                        item = self._detail(card[0], card[1], card[2], pref_name)
                        if item:
                            yield item
                if len(cards) < _RESULT_CAP:
                    continue
                # 上限打ち切り → 業種で分割して取りこぼしを補完
                for cat_id in cats:
                    cq = f"{action}?{urlencode({'options_siteprefecture': pref_id, 'options_sitecat': cat_id})}"
                    csoup = self.get_soup(cq)
                    if csoup is None:
                        continue
                    for card in self._cards(csoup, action):
                        if card[0] not in seen:
                            seen.add(card[0])
                            item = self._detail(card[0], card[1], card[2], pref_name)
                            if item:
                                yield item

        # 一覧全ページで都道府県未設定の実績を補完
        base = url.rstrip("/")
        page = 1
        soup = top
        while True:
            cards = self._cards(soup, url)
            if not cards:
                break
            for card in cards:
                if card[0] in seen:
                    continue
                seen.add(card[0])
                item = self._detail(card[0], card[1], card[2], "")
                if item:
                    yield item
            page += 1
            if page > last:
                break
            soup = self.get_soup(f"{base}/page/{page}")
            if soup is None:
                break


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = EpressDesignScraper()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://www.epress-iflag.jp/designsample")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
