"""
一般社団法人 日本照明工業会（JLMA）— 会員一覧

取得対象:
    - 正会員（約163社）・賛助会員（約26社）の全社
    - 名称 / HP（リンクがある会社のみ）/ 会員区分（正会員・賛助会員）/ 五十音行
    - TEL・住所はページに掲載されていないため空欄

取得フロー:
    kaiin.htm 1 ページに全会員が静的 HTML で列挙されている（ページネーション無し・詳細ページ無し）。
      h2.h-2  … 「正会員（正会員数 N）」「賛助会員（賛助会員数 N）」→ 会員区分
      h3.h-3  … 五十音行（あ行 / か行 ...）
      ul > li … a.hmSanA（HP リンクあり）または span.hmSanA（リンク無し）
    各 li を文書順に走査し、直前の h2/h3 を会員区分/五十音行として 1 件ずつ即 yield する。
    a タグのリンク先は各社の外部 HP であり JLMA 内の詳細ページではない。

実行方法:
    python scripts/sites/government/jlma.py
    docker compose exec worker python /app/bin/run_flow.py --site-id jlma
"""

import logging
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

logger = logging.getLogger(__name__)

_KUBUN_RE = re.compile(r"(正会員|賛助会員)")


class Jlma(StaticCrawler):
    """一般社団法人 日本照明工業会 会員一覧 スクレイパー"""

    DELAY = 1.0
    EXTRA_COLUMNS = ["会員区分", "五十音行"]

    def parse(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            raise RuntimeError(f"会員一覧ページを取得できませんでした: {url}")

        kubun = ""
        gyo = ""
        seen = set()
        for el in soup.find_all(["h2", "h3", "li"]):
            classes = el.get("class") or []
            if el.name == "h2":
                m = _KUBUN_RE.search(el.get_text(strip=True))
                # 会員区分見出し以外の h2 が来たら区分を解除（本文外の混入防止）
                kubun = m.group(1) if m else ""
                gyo = ""
                continue
            if el.name == "h3":
                if kubun and "h-3" in classes:
                    gyo = el.get_text(strip=True)
                continue
            # li
            if not kubun or "w50p" not in classes:
                continue
            node = el.select_one(".hmSanA")
            if node is None:
                continue
            name = re.sub(r"\s+", " ", node.get_text(" ", strip=True).replace("　", " ")).strip()
            if not name:
                continue
            hp = ""
            if node.name == "a" and node.get("href"):
                hp = urljoin(url, node["href"].strip())
            key = (kubun, name)
            if key in seen:
                continue  # 同一区分内の重複掲載（例: ら行ブロックの二重記載）を除外
            seen.add(key)

            yield {
                Schema.URL: url,
                Schema.NAME: name,
                Schema.HP: hp,
                Schema.CAT_SITE: kubun,
                "会員区分": kubun,
                "五十音行": gyo,
            }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    scraper = Jlma()
    scraper.execute("https://www.jlma.or.jp/about/kaiin.htm")
