"""
カラーミーショップ ショップ事例 — カラーミーショップ導入ショップ一覧 + 各ショップの特商法表記

取得対象:
    - https://shop-pro.jp/cases/shops/ に掲載された全ショップ (海外のみのショップは除外)
    - 一覧: ショップ名 / 遷移先URL(HP) / カテゴリー / 地域(都道府県タグ)
    - 各ショップの特定商取引法表記: 販売業者名 / 郵便番号 / 所在地 / 電話番号 / 運営責任者

取得フロー:
    1. 一覧 (1ページに全件・ページ送り無し) の li.shop-list__item を走査
    2. 各ショップURL に ?mode=sk を付けた特商法ページを取得
       (カラーミー標準テンプレートは dl.skpr_detail の dt/dd)
    3. WordPress 連携など ?mode=sk が効かないショップは、ページ内の
       「特定商取引」リンクを辿って th/td・dt/dd のラベルから同じ項目を取得
    4. 1 ショップ取得ごとに即 yield

実行方法:
    python scripts/sites/ec/shop_pro_2.py
    docker compose exec worker python /app/bin/run_flow.py --site-id shop_pro_2
"""

import logging
import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urldefrag, urlparse, urlencode, parse_qsl, urlunparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

import requests

from src.framework.static import StaticCrawler
from src.const.schema import Schema

logger = logging.getLogger(__name__)

_PREFS = (
    "北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|"
    "神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|"
    "大阪府|兵庫県|奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|"
    "福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県"
)
_PREF_SET = set(_PREFS.split("|"))
_PREF_RE = re.compile(rf"^\s*(?:〒?\s*\d{{3}}-?\d{{4}}\s*)?({_PREFS})")
_ZIP_RE = re.compile(r"〒?\s*(\d{3})-?(\d{4})")
_TEL_RE = re.compile(r"0\d{1,4}[-‐－ー(（)）\s]?\d{1,4}[-‐－ー)）\s]?\d{3,4}")

# 特商法ラベル (先に一致したものを採用)
_LABELS = {
    "seller": ("販売業者", "事業者の名称", "事業者名", "販売事業者", "会社名", "社名"),
    "rep": ("運営統括責任者", "運営責任者", "代表責任者", "責任者", "代表者"),
    "zip": ("郵便番号",),
    "addr": ("所在地", "住所"),
    "tel": ("電話番号", "TEL", "連絡先電話番号", "お問い合わせ先電話番号"),
}


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").replace("\u3000", " ")).strip()


class _Text:
    """文字列を get_text() 互換で扱う軽量ラッパー (strong ラベル形式の値用)。"""

    def __init__(self, text: str):
        self._text = text

    def get_text(self, *args, **kwargs) -> str:
        return self._text


def _with_mode_sk(url: str) -> str:
    """ショップURLに mode=sk クエリを付与する (既存クエリは保持)。"""
    p = urlparse(url)
    q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True) if k != "mode"]
    q.append(("mode", "sk"))
    return urlunparse(p._replace(query=urlencode(q), fragment=""))


class ShopPro2Crawler(StaticCrawler):
    """カラーミーショップ ショップ事例 スクレイパー"""

    DELAY = 1.0
    TIMEOUT = 15
    EXTRA_COLUMNS = ["販売業者名", "運営責任者", "地域タグ", "特商法URL"]

    # ------------------------------------------------------------------
    def parse(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            return
        items = soup.select("li.shop-list__item")
        self.total_items = len(items)

        seen = set()
        for li in items:
            a = li.select_one("a.card[href]") or li.select_one("a[href]")
            if not a:
                continue
            shop_url = urljoin(url, a["href"].strip())
            if shop_url in seen:
                continue
            seen.add(shop_url)

            title = li.select_one(".card__title")
            name = _clean(title.get_text(" ", strip=True)) if title else ""
            tags = [_clean(t.get_text(strip=True)) for t in li.select(".card__tag-list .tag")]
            prefs = [t for t in tags if t in _PREF_SET]
            regions = [t for t in tags if t in _PREF_SET or t == "海外"]
            cats = [t for t in tags if t not in _PREF_SET and t != "海外"]

            # 備考: 海外除く → 国内都道府県タグが無く「海外」タグのみのショップを除外
            if "海外" in tags and not prefs:
                continue

            info = self._fetch_tokusho(shop_url)

            addr_full = info.get("addr", "")
            m = _PREF_RE.match(addr_full)
            if m:
                pref = m.group(1)
                addr = _clean(addr_full[m.end():])
            else:
                pref = prefs[0] if prefs else ""
                addr = _clean(_ZIP_RE.sub("", addr_full, count=1)) if addr_full else ""

            yield {
                Schema.URL: info.get("url") or url,
                Schema.NAME: name,
                Schema.PREF: pref,
                Schema.POST_CODE: info.get("zip", ""),
                Schema.ADDR: addr,
                Schema.TEL: info.get("tel", ""),
                Schema.HP: shop_url,
                Schema.CAT_SITE: "/".join(cats),
                "販売業者名": info.get("seller", ""),
                "運営責任者": info.get("rep", ""),
                "地域タグ": "/".join(regions),
                "特商法URL": info.get("url", ""),
            }

    # ------------------------------------------------------------------
    def _safe_soup(self, url: str):
        try:
            return self.get_soup(url)
        except requests.exceptions.RequestException as e:
            logger.warning("特商法ページ取得失敗: %s — %s", url, e)
            return None

    def _fetch_tokusho(self, shop_url: str) -> dict:
        """?mode=sk → 取れなければ「特定商取引」リンク先、の順で特商法情報を取得する。"""
        sk_url = _with_mode_sk(shop_url)
        soup = self._safe_soup(sk_url)
        if soup is None:
            return {}
        info = self._extract(soup)
        if info.get("seller") or info.get("addr"):
            info["url"] = sk_url
            return info

        # ?mode=sk が効かない (WordPress 連携等) → 特商法リンクを辿る
        # (独自ドメイン + WordPress 等は {account}.shop-pro.jp/?mode=sk へのリンクを持つことが多い)
        link = None
        # 自ページへのアンカー (?mode=sk#xxx) を拾わないよう fragment を除いて比較する
        for a in soup.find_all("a", href=True):
            href = urldefrag(urljoin(sk_url, a["href"]))[0]
            if "mode=sk" in href and href != sk_url:
                link = href
                break
        if not link:
            for a in soup.find_all("a", href=True):
                txt = a.get_text(" ", strip=True)
                if "特定商取引" in txt or "特商法" in txt:
                    link = urldefrag(urljoin(sk_url, a["href"]))[0]
                    break
        if not link or link == sk_url:
            return {}
        soup2 = self._safe_soup(link)
        if soup2 is None:
            return {}
        info = self._extract(soup2)
        if info:
            info["url"] = link
        return info

    @staticmethod
    def _pairs(soup):
        """dt/dd・th/td のラベル/値ペアを列挙する。"""
        for dt in soup.find_all("dt"):
            dd = dt.find_next_sibling(["dd", "dt"])
            if dd is not None and dd.name == "dd":
                yield _clean(dt.get_text(" ", strip=True)), dd
        for tr in soup.find_all("tr"):
            cells = tr.find_all(["th", "td"], recursive=False)
            for i in range(0, len(cells) - 1, 2):
                yield _clean(cells[i].get_text(" ", strip=True)), cells[i + 1]
        # 新テンプレート: 見出し(h3.c-section__label / h4.c-tbl-list__th 等) + 直後の兄弟要素
        _heads = {"h2", "h3", "h4", "h5", "h6"}
        for h in soup.find_all(list(_heads)):
            nxt = h.find_next_sibling()
            if nxt is not None and nxt.name not in _heads:
                yield _clean(h.get_text(" ", strip=True)), nxt
        # 自由テンプレート: <p><strong>販売業者</strong> 値 <br><br><strong>…</strong>
        for st in soup.find_all(["strong", "b"]):
            parts = []
            for sib in st.next_siblings:
                if getattr(sib, "name", None) in ("strong", "b"):
                    break
                parts.append(sib.get_text(" ", strip=True) if hasattr(sib, "get_text") else str(sib))
            yield _clean(st.get_text(" ", strip=True)), _Text(" ".join(parts))

    def _extract(self, soup) -> dict:
        found = {}
        for label, node in self._pairs(soup):
            if not label or len(label) > 20:
                continue
            for key, cands in _LABELS.items():
                if key in found:
                    continue
                if any(c in label for c in cands):
                    # 「責任者」ラベルが「販売業者」に誤一致しないよう、販売業者系は先に判定済み
                    if key == "rep" and any(c in label for c in _LABELS["seller"][:3]):
                        continue
                    if key == "addr" and "メール" in label:
                        continue
                    val = _clean(node.get_text(" ", strip=True))
                    if val:
                        found[key] = val
                    break

        out = {}
        if "seller" in found:
            out["seller"] = found["seller"][:100]
        if "rep" in found:
            out["rep"] = found["rep"][:60]
        addr = found.get("addr", "")
        zip_src = found.get("zip", "") or addr
        mz = _ZIP_RE.search(zip_src) or re.search(r"(\d{3})(\d{4})", zip_src)
        if mz:
            out["zip"] = f"{mz.group(1)}-{mz.group(2)}"
        if addr:
            out["addr"] = addr[:200]
        tel = found.get("tel", "")
        mt = _TEL_RE.search(tel)
        if mt:
            out["tel"] = mt.group(0).strip()
        return out


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = ShopPro2Crawler()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://shop-pro.jp/cases/shops/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
