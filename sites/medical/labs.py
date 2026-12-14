"""
技工士ドットコム 歯科技工所検索 — 全国の歯科技工所 (47都道府県)

対象サイト: https://labs.giko4.com/#area

取得対象:
    全国の都道府県・保健所設置市・特別区が別々に公表している歯科技工所一覧を
    技工士ドットコムが1つにまとめたデータ (2026-11-23 取得版で 19,901件)。全都道府県分を全件取得する。

取得フロー:
    サイトはサーバー側の処理が無い静的 SPA で、画面 (/#area, /area/{01-47} 等) は全て
    data/labs.json を読んで描画している (assets/app.js 参照)。
    そのため引数 url から urljoin で data/labs.json を導出し、1リクエストで全件取得して
    1件ずつ即 yield する (個別の詳細ページは存在せず、詳細は一覧行の展開表示のみ)。

labs.json の構造:
    meta.fields      : ["number","name","postal","address","phone","representative","opened",
                        "pref","city","src","note","inhouse","opened_is_notice","id","listed","pin"]
    meta.prefectures : 都道府県名 (pref は "01"〜"47" の JIS コード)
    meta.sources     : 出典自治体 [{j: 自治体名, p: 都道府県, url: 自治体一覧 URL}] (src はこの添字)
    meta.fetched     : データ取得日 (= 掲載更新日)
    labs             : 上記 fields 順の配列

備考:
    - 電話番号の記載率は約3割、郵便番号は約3割、開設日は約4.5割 (自治体一覧に無いものは空)。
      電話番号の "-" / "0" 等の数字を含まないプレースホルダは空にする。
    - opened_is_notice=1 の行は開設日ではなく「開設届日」(開設日区分で区別)。
    - 開設者は法人のみ掲載 (サイト方針 representative_included=corporate_only)。
    - note (運営者による備考) は自由記述のため取得しない。HP 列はサイトに無い。
    - 利用規約: giko4.com (トップ/about/keisai-rule) にスクレイピング・クローリングの禁止条項なし。
      robots.txt は Allow: /。

実行方法:
    python scripts/sites/medical/labs.py

    docker compose exec worker python /app/bin/run_flow.py --site-id labs
"""

import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema


def _s(value) -> str:
    if value is None:
        return ""
    return " ".join(str(value).split())


class LabsScraper(StaticCrawler):
    """技工士ドットコム 歯科技工所検索 (全国) スクレイパー"""

    DELAY = 0.0
    ITEM_DELAY = 0.0  # 1リクエストで全件取得するため yield ごとの待機は不要
    TIMEOUT = 90      # labs.json は約3MB
    EXTRA_COLUMNS = [
        "歯科技工所番号",
        "開設日",
        "開設日区分",
        "開設者",
        "市区町村",
        "院内技工所",
        "出典自治体",
        "出典(自治体一覧)URL",
        "掲載更新日",
        "技工所ID",
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        json_url = urljoin(url, "data/labs.json")
        response = self.session.get(json_url, timeout=self.TIMEOUT)
        response.raise_for_status()
        data = response.json()

        meta = data["meta"]
        fields = meta["fields"]
        prefs = meta.get("prefectures", [])
        sources = meta.get("sources", [])
        fetched = _s(meta.get("fetched"))
        idx = {name: i for i, name in enumerate(fields)}

        def get(row, key):
            i = idx.get(key)
            return row[i] if i is not None and i < len(row) else ""

        self.logger.info("labs.json: %d件 (取得日 %s)", len(data["labs"]), fetched)
        for row in data["labs"]:
            name = _s(get(row, "name"))
            if not name:
                continue
            pref_code = _s(get(row, "pref"))
            pref = prefs[int(pref_code) - 1] if pref_code.isdigit() and 0 < int(pref_code) <= len(prefs) else ""
            src = get(row, "src")
            source = sources[src] if isinstance(src, int) and 0 <= src < len(sources) else {}
            if not pref:
                pref = _s(source.get("p"))
            phone = _s(get(row, "phone"))
            if not re.search(r"\d{2,}", phone) or re.fullmatch(r"0+", phone.replace("-", "")):
                phone = ""
            postal = _s(get(row, "postal"))
            opened = _s(get(row, "opened"))
            yield {
                Schema.NAME: name,
                Schema.PREF: pref,
                Schema.POST_CODE: postal,
                Schema.ADDR: _s(get(row, "address")),
                Schema.TEL: phone,
                Schema.OPEN_DATE: opened,
                Schema.CAT_SITE: "歯科技工所",
                "歯科技工所番号": _s(get(row, "number")),
                "開設日": opened,
                "開設日区分": ("開設届日" if get(row, "opened_is_notice") else "開設日") if opened else "",
                "開設者": _s(get(row, "representative")),
                "市区町村": _s(get(row, "city")),
                "院内技工所": "1" if get(row, "inhouse") else "",
                "出典自治体": _s(source.get("j")),
                "出典(自治体一覧)URL": _s(source.get("url")),
                "掲載更新日": fetched,
                "技工所ID": _s(get(row, "id")),
            }


if __name__ == "__main__":
    scraper = LabsScraper()
    scraper.execute("https://labs.giko4.com/#area")
