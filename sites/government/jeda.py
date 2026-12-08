"""
全日本電設資材卸業協同組合連合会（全日電材連 / JEDA）— 会員名簿

取得対象:
    - 会員名簿に掲載された全事業所（北海道〜沖縄、全45単組 / 約700件）
    - 名称 / 郵便番号 / 住所 / TEL / FAX / HP（ホームページアイコンがある事業所のみ）
      / 所属組合（単組名）/ ブロック / 詳細ページURL（/kinfo/{番号}）
    - /member/ は会員専用ページのため取得しない

取得フロー:
    /meibo は 1 ページに全件を静的 HTML で掲載するが、所属組合（単組）の表示が無い。
    そこで地域セレクト <select name="area_id"> の各 option（「九州ブロック / 福岡」など）
    について ?area_id={値} の絞り込みページを順に取得する（全45単組。件数の合計が
    「すべて表示」と同じ700件で、重複が無いことを確認済み）。
    各行は td.hmem2 が5列（事業所名 / 郵便番号 / 住所 / TEL / FAX）並ぶ表で、
    事業所名セルの a[href*="/kinfo/"] が詳細ページ、img[src*="homepage"] を含む a が HP。
    詳細ページ /kinfo/{番号} の項目は一覧と同じ（名称・住所・TEL・FAX・HP）ため取得しない。

注意:
    - 住所は大半が市区町村から始まり、都道府県名が付かない。都道府県は
      住所の先頭 → 単一県の単組名 の順に補完する。複数県にまたがる単組
      （東北 / 北陸 / 北関東 / 山陰 / 四国）で住所に県名が無い場合は空欄にする。

実行方法:
    python scripts/sites/government/jeda.py
    docker compose exec worker python /app/bin/run_flow.py --site-id jeda
"""

import logging
import re
import sys
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

logger = logging.getLogger(__name__)

_PREF_RE = re.compile(r"^(北海道|東京都|京都府|大阪府|.{2,3}県)")

# 単組名（「ブロック / 」以降、またはブロック名）→ 都道府県（1県に確定できるもののみ）
_UNION_PREF = [
    ("北海道", "北海道"),
    ("新潟", "新潟県"),
    ("茨城", "茨城県"),
    ("埼玉", "埼玉県"),
    ("東京ブロック", "東京都"),
    ("千葉", "千葉県"),
    ("神奈川", "神奈川県"),
    ("山梨", "山梨県"),
    ("愛知", "愛知県"),
    ("長野", "長野県"),
    ("静岡", "静岡県"),
    ("三重", "三重県"),
    ("岐阜", "岐阜県"),
    ("大阪", "大阪府"),
    ("京都", "京都府"),
    ("兵庫", "兵庫県"),
    ("奈良", "奈良県"),
    ("和歌山", "和歌山県"),
    ("滋賀", "滋賀県"),
    ("岡山", "岡山県"),
    ("広島", "広島県"),
    ("山口", "山口県"),
    ("北九州", "福岡県"),
    ("福岡", "福岡県"),
    ("佐賀", "佐賀県"),
    ("長崎", "長崎県"),
    ("大分", "大分県"),
    ("熊本", "熊本県"),
    ("宮崎", "宮崎県"),
    ("鹿児島", "鹿児島県"),
    ("沖縄", "沖縄県"),
]


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").replace("　", " ")).strip()


def _with_area(url: str, area_id: str) -> str:
    """引数 url のクエリに area_id を付与/置換した URL を返す。"""
    parts = urlparse(url)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k != "area_id"]
    query.append(("area_id", area_id))
    return urlunparse(parts._replace(query=urlencode(query)))


def _union_pref(union: str) -> str:
    for key, pref in _UNION_PREF:
        if key in union:
            return pref
    return ""


class Jeda(StaticCrawler):
    """全日本電設資材卸業協同組合連合会 会員名簿 スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["FAX", "所属組合", "ブロック", "詳細ページURL"]

    def parse(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            raise RuntimeError(f"会員名簿ページを取得できませんでした: {url}")

        options = []
        for opt in soup.select('select[name="area_id"] option'):
            value = (opt.get("value") or "").strip()
            label = _clean(opt.get_text())
            if value and label:
                options.append((value, label))
        if not options:
            raise RuntimeError(f"単組（area_id）の選択肢が見つかりません: {url}")

        seen = set()
        for area_id, label in options:
            list_url = _with_area(url, area_id)
            area_soup = self.get_soup(list_url)
            if area_soup is None:
                logger.warning("単組ページを取得できませんでした: %s (%s)", list_url, label)
                continue
            block, _, union = label.partition(" / ")
            union = union.strip() or block.strip()
            block = block.strip()

            for link in area_soup.select('td.hmem2 a[href*="/kinfo/"]'):
                detail_url = urljoin(list_url, link["href"].strip())
                if detail_url in seen:
                    continue
                tr = link.find_parent("tr")
                tds = tr.find_all("td", recursive=False) if tr else []
                if len(tds) < 5:
                    continue
                seen.add(detail_url)

                hp = ""
                for a in tds[0].find_all("a", href=True):
                    if a.find("img", src=re.compile(r"homepage")):
                        hp = a["href"].strip()
                        break

                addr = _clean(tds[2].get_text())
                m = _PREF_RE.match(addr)
                pref = m.group(1) if m else _union_pref(label)

                yield {
                    Schema.URL: list_url,
                    Schema.NAME: _clean(link.get_text()),
                    Schema.PREF: pref,
                    Schema.POST_CODE: _clean(tds[1].get_text()),
                    Schema.ADDR: addr,
                    Schema.TEL: _clean(tds[3].get_text()),
                    Schema.HP: hp,
                    "FAX": _clean(tds[4].get_text()),
                    "所属組合": union,
                    "ブロック": block,
                    "詳細ページURL": detail_url,
                }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    scraper = Jeda()
    scraper.execute("https://www.jeda.or.jp/meibo")
