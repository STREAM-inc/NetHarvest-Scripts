"""
国税庁 法人番号公表サイト（山梨県 全件・30列版） — houjin_bangou_3

運営: 国税庁 (National Tax Agency)
正規URL: https://www.houjin-bangou.nta.go.jp/download/
利用規約: https://www.houjin-bangou.nta.go.jp/riyokiyaku/index.html
    → 公共データ利用規約(第1.0版)準拠。スクレイピング/自動取得の禁止条項なし (出典記載が条件)。

取得対象 (備考):
    全件データ「CSV形式・Unicode」(30列版) の山梨県ファイル (zip 約2MB / 約3.6万件) を
    ダウンロードし、全行を出力する (絞り込みなし)。
    既存の houjin_bangou_2 (Shift_JIS 版) とは独立。

取得フロー:
    1. url (= /download/) から zenken/ を urljoin で導出し、生 HTML を取得
    2. id="csv-unicode" セクション内の <dt>山梨県</dt> 直後の doDownload(N) からファイル番号を取得
       (ファイル番号は月次更新で変わるため毎回 HTML から解決する)
    3. CSRF トークン付き POST でダウンロード → zip 内 CSV (UTF-8, ヘッダ無し, 30列) を行ごとに yield

CSV 列定義 (リソース定義書 0始まり):
    [1]法人番号 [2]処理区分 [4]更新年月日 [5]変更年月日 [6]商号又は名称 [8]法人種別
    [9]都道府県 [10]市区町村 [11]丁目番地等 [15]郵便番号 [16]国外所在地
    [18]登記記録の閉鎖等年月日 [22]法人番号指定年月日 [28]フリガナ
"""

import csv
import io
import re
import sys
import time
import zipfile
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

TARGET_PREF = "山梨県"

_TYPE_MAP = {
    "101": "国の機関",
    "201": "地方公共団体",
    "301": "株式会社",
    "302": "有限会社",
    "303": "合名会社",
    "304": "合資会社",
    "305": "合同会社",
    "399": "その他の設立登記法人",
    "401": "外国会社等",
    "499": "その他",
}

_PROCESS_MAP = {
    "01": "新規",
    "11": "商号又は名称の変更",
    "12": "国内所在地の変更",
    "13": "国外所在地の変更",
    "21": "登記記録の閉鎖等",
    "22": "登記記録の復活等",
    "71": "吸収合併",
    "72": "吸収合併無効",
    "81": "商号の登記の抹消",
    "99": "削除",
}

_TOKEN_RE = re.compile(r'<input[^>]*name="([^"]*CNSFWTokenProcessor[^"]*)"[^>]*value="([^"]*)"')
_DL_RE = re.compile(r"doDownload\((\d+)\)")
_ZIP7_RE = re.compile(r"^\d{7}$")


def _clean(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("　", " ")).strip()


def _unicode_section(html: str) -> str:
    """CSV形式・Unicode セクション (id=csv-unicode 〜 次の <h2>) を切り出す。"""
    s = html.find('id="csv-unicode"')
    if s < 0:
        return ""
    e = html.find("<h2", s + 20)
    return html[s:e if e > s else len(html)]


class HoujinBangou3Scraper(StaticCrawler):
    """国税庁 法人番号公表サイト 山梨県 全件 (CSV・Unicode 30列版)"""

    DELAY = 0.0      # CSV 行単位では待たない
    TIMEOUT = 120

    EXTRA_COLUMNS = [
        "法人種別",
        "法人番号指定年月日",
        "処理区分",
        "変更年月日",
        "閉鎖年月日",
    ]

    def parse(self, url: str):
        zenken_url = urljoin(url, "zenken/")
        html = self._get_html(zenken_url)
        if not html:
            raise RuntimeError(f"全件ダウンロードページの取得に失敗: {zenken_url}")

        sec = _unicode_section(html)
        file_no = self._find_file_no(sec, TARGET_PREF)
        if not file_no:
            raise RuntimeError(f"CSV形式・Unicode の {TARGET_PREF} ファイルが見つかりません")
        self.logger.info("%s (Unicode) file_no=%s", TARGET_PREF, file_no)
        self.total_items = 1

        content = self._download(zenken_url, html, file_no)
        with zipfile.ZipFile(io.BytesIO(content)) as zf:
            for name in zf.namelist():
                if not name.lower().endswith(".csv"):
                    continue
                count = 0
                with zf.open(name) as fp:
                    reader = csv.reader(io.TextIOWrapper(fp, encoding="utf-8-sig", newline=""))
                    for row in reader:
                        if len(row) < 29:
                            continue
                        item = self._build_item(row, url)
                        if item:
                            count += 1
                            yield item
                self.logger.info("  %s → %d 件", name, count)

    # ------------------------------------------------------------------
    def _get_html(self, page_url: str) -> str:
        """CSRF トークンを含む生 HTML (get_soup だとトークン抽出できないため session.get)。"""
        for attempt in range(3):
            try:
                resp = self.session.get(page_url, timeout=self.TIMEOUT)
                resp.raise_for_status()
                resp.encoding = "utf-8"
                return resp.text
            except Exception as e:  # noqa: BLE001
                self.logger.warning("ページ取得失敗 (%s, try=%d): %s", page_url, attempt + 1, e)
                time.sleep(min(2 ** attempt, 8))
        return ""

    @staticmethod
    def _find_file_no(section: str, pref: str) -> str:
        m = re.search(r"<dt[^>]*>\s*" + re.escape(pref) + r"\s*</dt>", section)
        if not m:
            return ""
        dm = _DL_RE.search(section, m.end())
        return dm.group(1) if dm else ""

    def _download(self, page_url: str, page_html: str, file_no: str) -> bytes:
        post_url = urljoin(page_url, "index.html")
        html = page_html
        for attempt in range(3):
            tok = _TOKEN_RE.search(html)
            if not tok:
                raise RuntimeError(f"CSRF トークンが見つかりません: {page_url}")
            try:
                resp = self.session.post(
                    post_url,
                    data={tok.group(1): tok.group(2), "event": "download", "selDlFileNo": file_no},
                    timeout=self.TIMEOUT,
                )
                resp.raise_for_status()
                if resp.content[:4] == b"PK\x03\x04":
                    return resp.content
                self.logger.warning("ZIP 以外の応答 (file_no=%s): %r", file_no, resp.content[:80])
            except Exception as e:  # noqa: BLE001 - ネットワーク系は再試行
                self.logger.warning("ダウンロード失敗 (file_no=%s, try=%d): %s", file_no, attempt + 1, e)
            time.sleep(min(2 ** attempt, 8))
            html = self._get_html(page_url) or html  # トークン取り直し
        raise RuntimeError(f"ダウンロード断念 (file_no={file_no})")

    def _build_item(self, row: list, source_url: str) -> dict | None:
        name = _clean(row[6])
        if not name:
            return None
        co_num = row[1].strip()
        pref, city, street = _clean(row[9]), _clean(row[10]), _clean(row[11])
        addr = "".join(p for p in (pref, city, street) if p) or _clean(row[16])
        zip_raw = row[15].strip()
        zip_fmt = f"{zip_raw[:3]}-{zip_raw[3:]}" if _ZIP7_RE.match(zip_raw) else zip_raw
        type_code = row[8].strip()
        proc = row[2].strip()
        return {
            Schema.CO_NUM: co_num,
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.ADDR: addr,
            Schema.POST_CODE: zip_fmt,
            Schema.URL: urljoin(source_url, f"/henkorireki-johoto.html?selHoujinNo={co_num}"),
            "法人種別": _TYPE_MAP.get(type_code, type_code),
            "法人番号指定年月日": row[22].strip(),
            "処理区分": f"{proc} {_PROCESS_MAP[proc]}" if proc in _PROCESS_MAP else proc,
            "変更年月日": row[5].strip(),
            "閉鎖年月日": row[18].strip(),
        }


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    scraper = HoujinBangou3Scraper()
    # 🔒 sites.yml の url と完全一致させること (SSOT = sites.yml)
    scraper.execute("https://www.houjin-bangou.nta.go.jp/download/")
    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
