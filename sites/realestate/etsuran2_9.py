# -*- coding: utf-8 -*-
"""
国土交通省 建設業者・宅建業者等企業情報検索システム【宅地建物取引業者】全件・全国

対象サイト: https://etsuran2.mlit.go.jp/TAKKEN/takkenKensaku.do?outPutKbn=1
出典      : 国土交通省 建設業者・宅建業者等企業情報検索システム、PDL1.0
            (https://www.digital.go.jp/resources/open_data/public_data_license_v1.0)

絞り込み条件なしで全宅建業者を取得する (etsuran2_8 は新規免許 (1) のみで別物)。

取得フロー:
    1. takkenKensaku.do (GET) で検索フォーム form#tkModel の初期値を取得
    2. 免許行政庁 (licenseNoKbn) 単位で CMD=search を POST
       01〜47 (都道府県知事。01 北海道は 51〜64 の振興局コードも含む) → 00 国土交通大臣 → -1 信託会社等
       choice=1 (本店のみ) にすると 1 業者 = 1 行になり、全行政庁を通して重複がない
       (kenCode=事務所所在地で分割すると大臣免許・支店行が複数県で重複する)
    3. CMD=selectPage + pageListNo1/2/dispPage に、直前応答の resultCount / pageCount /
       sv_* を全部付けて POST しないと常に 1 ページ目が返るため、応答の form 値をそのまま引き継ぐ
    4. 1 行ごとに詳細 2 画面を取得して即 yield
       - tkGaiyo.do   : 商号/代表者/主たる事務所/電話番号/法人・個人の別/兼業/資本金 等
       - tkJimusyo.do : 事務所一覧 (郵便番号は本店 (区分=主) 行のみに載る。区分=従 = 従たる事務所)

ページ送りの検証と行政庁単位のリトライ:
    応答の pageListNo1 が要求ページと異なる、一覧行が 0 行、走査行数 ≠ 検索結果件数 の場合は
    その行政庁を検索からやり直す (最大 AUTH_ATTEMPTS 回、出力済みは detail_key で除外)。
    1 検索の件数上限は実測で東京都 32,306 件まで全ページ取得できることを確認済み。
"""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path
from typing import Dict, Generator, List, Optional, Set, Tuple
from urllib.parse import urlencode, urljoin

import bs4
import requests

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.const.schema import Schema
from src.framework.static import StaticCrawler

PREF_NAMES = [
    "北海道", "青森県", "岩手県", "宮城県", "秋田県", "山形県", "福島県", "茨城県",
    "栃木県", "群馬県", "埼玉県", "千葉県", "東京都", "神奈川県", "新潟県", "富山県",
    "石川県", "福井県", "山梨県", "長野県", "岐阜県", "静岡県", "愛知県", "三重県",
    "滋賀県", "京都府", "大阪府", "兵庫県", "奈良県", "和歌山県", "鳥取県", "島根県",
    "岡山県", "広島県", "山口県", "徳島県", "香川県", "愛媛県", "高知県", "福岡県",
    "佐賀県", "長崎県", "熊本県", "大分県", "宮崎県", "鹿児島県", "沖縄県",
]

# (licenseNoKbn, 表示名): 47 都道府県知事 → 国土交通大臣 → 信託会社等
AUTHORITIES: List[Tuple[str, str]] = (
    [(f"{i:02d}", f"{name}知事") for i, name in enumerate(PREF_NAMES, start=1)]
    + [("00", "国土交通大臣"), ("-1", "信託会社等")]
)

DISP_COUNT = "50"  # 選択肢の最大 (ネットワーク堅牢性のため 50 件以下)
MAX_ATTEMPTS = 3  # 1 リクエストあたりのリトライ上限
AUTH_ATTEMPTS = 3  # ページ送りが止まった行政庁を検索からやり直す上限

DETAIL_KEY_RE = re.compile(r"js_ShowDetail\(\s*'([^']+)'\s*\)")
PREF_RE = re.compile(r"^(北海道|東京都|京都府|大阪府|.{2,3}県)")
RENEWAL_RE = re.compile(r"[(（]\s*(\d+)\s*[)）]")
POST_RE = re.compile(r"〒?\s*(\d{3})\s*[-－ー]\s*(\d{4})")
VALID_FROM_RE = re.compile(r"^(.+?日)\s*から")


class _PageStall(Exception):
    """ページ送りが途中で止まった (行政庁単位でやり直す)。"""


def _norm(text: Optional[str]) -> str:
    if not text:
        return ""
    return re.sub(r"\s+", " ", text.replace("　", " ")).strip()


def _compact(text: Optional[str]) -> str:
    return _norm(text).replace(" ", "")


def _split_pref(address: str) -> Tuple[str, str]:
    addr = _norm(address)
    m = PREF_RE.match(addr)
    if not m:
        return "", addr
    return m.group(1), addr[m.end():].strip()


def _split_post(address: str) -> Tuple[str, str]:
    """"〒154-0011 東京都…" → ("154-0011", "東京都…")。"""
    addr = _norm(address)
    m = POST_RE.match(addr)
    if not m:
        return "", addr
    return f"{m.group(1)}-{m.group(2)}", addr[m.end():].strip()


class MlitTakkenAllNationwideScraper(StaticCrawler):
    """宅地建物取引業者 — 全国・全件 (免許行政庁単位で分割)"""

    DELAY = 0.3  # 公的サーバーのため 200ms 以上空ける
    ITEM_DELAY = 0.0

    EXTRA_COLUMNS = [
        "免許行政庁",
        "免許証番号",
        "免許年月日",
        "免許の有効期間",
        "免許(更新)回数",
        "最初の免許年月日",
        "法人・個人区分",
        "代表者名_カナ",
        "うち、専任の宅地建物取引士の数",
        "加入している宅地建物取引業保証協会",
        "所属団体",
        "兼業情報",
        "従たる事務所数",
        "従たる事務所情報",
    ]

    # ------------------------------------------------------------------ setup
    def _setup(self):
        super()._setup()
        self.session.headers.update(
            {
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "ja,en-US;q=0.9",
            }
        )

    # -------------------------------------------------------------- utilities
    def _post(self, url: str, data: Dict[str, str]) -> bs4.BeautifulSoup:
        """Shift_JIS の Struts 画面へ POST する (DELAY 待機 + 上限付きリトライ)。"""
        last_error: Optional[Exception] = None
        for attempt in range(MAX_ATTEMPTS):
            time.sleep(self.DELAY)
            try:
                res = self.session.post(
                    url, data=data, timeout=self.TIMEOUT, headers={"Referer": url}
                )
                res.raise_for_status()
                res.encoding = "cp932"
                return bs4.BeautifulSoup(res.text, "html.parser")
            except requests.exceptions.RequestException as e:
                last_error = e
                self.logger.warning(
                    "POST 失敗 (%d/%d): %s — %s", attempt + 1, MAX_ATTEMPTS, url, e
                )
                time.sleep(min(2 ** attempt, 8))
        raise RuntimeError(f"POST が {MAX_ATTEMPTS} 回失敗しました: {url}") from last_error

    @staticmethod
    def _form_state(soup: bs4.BeautifulSoup) -> Dict[str, str]:
        """画面内 form の input/select の現在値を辞書化する (resultCount/pageCount/sv_* 含む)。"""
        state: Dict[str, str] = {}
        form = soup.find("form", id="tkModel") or soup
        for inp in form.find_all("input"):
            name = inp.get("name")
            if not name:
                continue
            itype = (inp.get("type") or "text").lower()
            if itype in ("radio", "checkbox"):
                if inp.has_attr("checked"):
                    state[name] = inp.get("value", "")
            elif itype in ("button", "submit", "image", "reset"):
                continue
            else:
                state[name] = inp.get("value", "") or ""
        for sel in form.find_all("select"):
            name = sel.get("name")
            if not name:
                continue
            chosen = sel.find("option", selected=True) or sel.find("option")
            state[name] = (chosen.get("value", "") if chosen else "") or ""
        return state

    @staticmethod
    def _result_count(soup: bs4.BeautifulSoup) -> int:
        m = re.search(r"検索結果[：:]\s*([\d,]+)\s*件", soup.get_text(" ", strip=True))
        return int(m.group(1).replace(",", "")) if m else 0

    @staticmethod
    def _page_count(state: Dict[str, str]) -> int:
        try:
            return max(1, int(state.get("pageCount") or 1))
        except ValueError:
            return 1

    @staticmethod
    def _rows(soup: bs4.BeautifulSoup) -> List[Dict[str, str]]:
        """列: No. / 免許行政庁 / 免許証番号 / 商号又は名称 / 代表者名 / 事務所名 / 所在地"""
        table = soup.find("table", class_="re_disp")
        if not table:
            return []
        rows: List[Dict[str, str]] = []
        for tr in table.find_all("tr"):
            tds = tr.find_all("td", recursive=False)
            if len(tds) < 6:
                continue
            link = tds[3].find("a")
            if not link:
                continue
            m = DETAIL_KEY_RE.search(link.get("onclick", "") or "")
            if not m:
                continue
            rows.append(
                {
                    "detail_key": m.group(1),
                    "免許行政庁": _norm(tds[1].get_text()),
                    "免許証番号": _compact(tds[2].get_text()),
                    "名称": _norm(link.get_text()).rstrip("※").strip(),
                    "代表者名": _norm(tds[4].get_text()),
                }
            )
        return rows

    @staticmethod
    def _detail_fields(soup: bs4.BeautifulSoup) -> Dict[str, Dict[str, str]]:
        """業者概要画面の th/td を {ラベル: {"value":..., "kana":...}} へ。"""
        fields: Dict[str, Dict[str, str]] = {}
        for tr in soup.find_all("tr"):
            th = tr.find("th")
            td = tr.find("td")
            if not th or not td:
                continue
            label = _norm(th.get_text(" ")).replace(" ", "")
            if not label or label in fields:
                continue
            phonetic = td.find("p", class_="phonetic")
            kana = _norm(phonetic.get_text()) if phonetic else ""
            if phonetic:
                phonetic.extract()
            fields[label] = {"value": _norm(td.get_text(" ")), "kana": kana}
        return fields

    @staticmethod
    def _list_section(soup: bs4.BeautifulSoup, title: str) -> List[List[str]]:
        """見出し表 (re_summ_sc2tit) の列名に title を含む直後の re_summ_sc2 の非空行。

        No. 列は th のため、返す各行は td セルのみ (No. を含まない)。
        """
        for tit in soup.find_all("table", class_="re_summ_sc2tit"):
            if title not in tit.get_text(" ", strip=True):
                continue
            body = tit.find_next("table", class_="re_summ_sc2")
            if not body:
                return []
            out = []
            for tr in body.find_all("tr"):
                cells = [_norm(td.get_text(" ")) for td in tr.find_all("td")]
                if any(cells):
                    out.append(cells)
            return out
        return []

    @staticmethod
    def _field(fields: Dict[str, Dict[str, str]], *keywords: str) -> Dict[str, str]:
        for label, data in fields.items():
            if all(k in label for k in keywords):
                return data
        return {"value": "", "kana": ""}

    def _fetch_jimusyo(self, jimusyo_url: str, key: str) -> bs4.BeautifulSoup:
        """事務所一覧 (tkJimusyo.do)。稀に表の無い応答が返るため上限付きで取り直す。"""
        soup = None
        for attempt in range(MAX_ATTEMPTS):
            soup = self._post(jimusyo_url, {"CMD": "init", "sv_licenseNo": key, "caller": "TK"})
            if self._list_section(soup, "事務所の区分"):
                return soup
            self.logger.warning("事務所一覧が空 (%d/%d): %s", attempt + 1, MAX_ATTEMPTS, key)
            time.sleep(min(2 ** attempt, 8))
        return soup

    # ------------------------------------------------------------------ item
    def _build_item(
        self, detail_url: str, row: Dict[str, str],
        gaiyo: bs4.BeautifulSoup, jimusyo: bs4.BeautifulSoup,
    ) -> dict:
        fields = self._detail_fields(gaiyo)
        name_f = self._field(fields, "商号")
        rep_f = self._field(fields, "代表者")
        main_addr = self._field(fields, "主たる事務所", "所在地")["value"]

        # 兼業 / 所属団体 (No. 列を除いた値)
        kengyo = [c[0] for c in self._list_section(gaiyo, "兼業") if c and c[0]]
        dantai = [c[0] for c in self._list_section(gaiyo, "所属団体") if c and c[0]]

        # 事務所一覧: (No.=th) / 名称 / 事務所の区分 / 設置年月日 / 所在地 / 電話番号
        post_code = ""
        branches: List[str] = []
        for cells in self._list_section(jimusyo, "事務所の区分"):
            if len(cells) < 5:
                continue
            office, kubun, est, addr, tel = cells[:5]
            if kubun == "主":
                post_code, addr_wo_post = _split_post(addr)
                if not main_addr:
                    main_addr = addr_wo_post
            elif kubun == "従":
                branches.append(" | ".join(x for x in (office, est, addr, tel) if x))

        pref, addr_rest = _split_pref(main_addr)
        license_no = self._field(fields, "免許証番号")["value"]
        renewal_m = RENEWAL_RE.search(row["免許証番号"] or license_no)
        period = self._field(fields, "免許の有効期間")["value"]
        valid_from = VALID_FROM_RE.match(period)

        return {
            Schema.URL: f"{detail_url}?{urlencode({'sv_licenseNo': row['detail_key']})}",
            Schema.NAME: name_f["value"] or row["名称"],
            Schema.NAME_KANA: name_f["kana"],
            Schema.PREF: pref,
            Schema.POST_CODE: post_code,
            Schema.ADDR: addr_rest,
            Schema.TEL: self._field(fields, "電話番号")["value"],
            Schema.REP_NM: rep_f["value"] or row["代表者名"],
            Schema.EMP_NUM: _compact(self._field(fields, "総従事者数")["value"]),
            Schema.CAP: _compact(self._field(fields, "資本金")["value"]),
            "免許行政庁": row["免許行政庁"],
            "免許証番号": license_no or row["免許証番号"],
            "免許年月日": valid_from.group(1) if valid_from else "",
            "免許の有効期間": period,
            "免許(更新)回数": str(int(renewal_m.group(1))) if renewal_m else "",
            "最初の免許年月日": self._field(fields, "最初の免許年月日")["value"],
            "法人・個人区分": self._field(fields, "法人", "個人")["value"],
            "代表者名_カナ": rep_f["kana"],
            "うち、専任の宅地建物取引士の数": _compact(
                self._field(fields, "専任", "宅地建物取引士")["value"]
            ),
            "加入している宅地建物取引業保証協会": self._field(fields, "保証協会")["value"],
            "所属団体": " / ".join(dantai),
            "兼業情報": " / ".join(kengyo),
            "従たる事務所数": str(len(branches)),
            "従たる事務所情報": " / ".join(branches),
        }

    # ------------------------------------------------------------ 行政庁 1 回分
    def _scan_authority(
        self, url: str, base_state: Dict[str, str],
        kbn: str, label: str, seen_keys: Set[str],
    ) -> Generator[dict, None, None]:
        gaiyo_url = urljoin(url, "tkGaiyo.do")
        jimusyo_url = urljoin(url, "tkJimusyo.do")

        search_data = dict(base_state)
        search_data.update(
            {
                "CMD": "search", "licenseNoKbn": kbn, "kenCode": "", "choice": "1",
                "dispCount": DISP_COUNT, "dispPage": "1",
            }
        )
        list_soup = self._post(url, search_data)
        list_state = self._form_state(list_soup)
        total = self._result_count(list_soup)
        total_pages = self._page_count(list_state)
        self.logger.info("=== %s (%s): 検索結果 %d 件 / %d ページ ===", label, kbn, total, total_pages)
        if total == 0:
            return

        scanned = yielded = 0
        for page_no in range(1, total_pages + 1):
            if page_no == 1:
                page_soup = list_soup
            else:
                page_data = dict(list_state)
                page_data.update(
                    {
                        "CMD": "selectPage",
                        "pageListNo1": str(page_no),
                        "pageListNo2": str(page_no),
                        "dispPage": str(page_no),
                    }
                )
                page_soup = self._post(url, page_data)
                shown = self._form_state(page_soup).get("pageListNo1", "")
                if shown != str(page_no):
                    raise _PageStall(f"{label}: {page_no} ページ目を要求したが {shown or '?'} が返った")

            rows = self._rows(page_soup)
            if not rows:
                raise _PageStall(f"{label}: {page_no} ページ目の一覧行が 0 行")
            scanned += len(rows)

            for row in rows:
                key = row["detail_key"]
                if key in seen_keys:
                    continue
                detail_data = dict(list_state)
                detail_data.update({"CMD": "", "sv_licenseNo": key})
                gaiyo = self._post(gaiyo_url, detail_data)
                jimusyo = self._fetch_jimusyo(jimusyo_url, key)
                if not gaiyo.find("table", class_="re_summ"):
                    self.logger.warning("詳細を取得できませんでした: %s %s", key, row["名称"])
                    continue
                seen_keys.add(key)
                yielded += 1
                yield self._build_item(gaiyo_url, row, gaiyo, jimusyo)

        self.logger.info("%s (%s): 検索結果 %d / 走査 %d / 出力 %d", label, kbn, total, scanned, yielded)
        if scanned != total:
            raise _PageStall(f"{label}: 一覧走査 {scanned} 件 ≠ 検索結果件数 {total} 件")

    # ------------------------------------------------------------------ parse
    def parse(self, url: str) -> Generator[dict, None, None]:
        form_soup = self.get_soup(url)
        if form_soup is None:
            raise RuntimeError(f"検索フォームを取得できませんでした: {url}")
        base_state = self._form_state(form_soup)

        seen_keys: Set[str] = set()
        failed: List[str] = []
        for kbn, label in AUTHORITIES:
            for attempt in range(AUTH_ATTEMPTS):
                try:
                    yield from self._scan_authority(url, base_state, kbn, label, seen_keys)
                    break
                except _PageStall as e:
                    self.logger.warning(
                        "ページ送り停止 (%d/%d): %s → 行政庁単位でリトライ", attempt + 1, AUTH_ATTEMPTS, e
                    )
                    time.sleep(min(2 ** (attempt + 1), 16))
            else:
                self.logger.error("%s (%s): リトライ上限に達したため取得不完全", label, kbn)
                failed.append(label)

        if failed:
            raise RuntimeError(f"ページ送りが完走しなかった免許行政庁: {', '.join(failed)}")


# ====================== ローカル実行用エントリーポイント ======================
if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    scraper = MlitTakkenAllNationwideScraper()
    scraper.execute("https://etsuran2.mlit.go.jp/TAKKEN/takkenKensaku.do?outPutKbn=1")
    print(f"\n取得件数: {scraper.item_count}")
    print(f"出力先:   {scraper.output_filepath}")
