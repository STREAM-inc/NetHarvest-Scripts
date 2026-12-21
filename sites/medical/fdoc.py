"""
対象サイト: https://fdoc.jp/clinic/list/index/?medical_subjects41=1
fdoc医療（内科・眼科） — EPARKクリニック・病院 (fdoc.jp) 医院情報スクレイパー

備考指定:
- 眼科(medical_subjects41=1)と内科(medical_subjects7=1)の一覧を都道府県別
  (/clinic/list/index/rgid/{1..47}/) に全ページ巡回 (20件/ページ, rel=next)
- 詳細 /clinic/detail/index/id/{ID}/ から 名称/住所/都道府県/電話/診療時間/休診日/
  診療科目/最寄り駅 を取得
- 電話は詳細『基本情報』の「電話番号」欄の通常番号。050 始まりの自動応答番号は採用しない
"""
import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

# 備考指定の診療科目フィルタ (眼科=41, 内科=7)。起点 url のクエリが先頭に来る。
SUBJECT_PARAMS = ["medical_subjects41", "medical_subjects7"]
PREF_CODES = range(1, 48)  # rgid = JIS 都道府県コード
MAX_PAGES_PER_LIST = 3000

_DETAIL_RE = re.compile(r"/clinic/detail/index/id/(\d+)/?$")
_PREF_RE = re.compile(r"^(東京都|北海道|(?:京都|大阪)府|.{2,3}県)")
_TEL_RE = re.compile(r"0\d{1,4}-?\d{1,4}-?\d{3,4}")
_DAYS = ["月", "火", "水", "木", "金", "土", "日", "祝"]


def _clean(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\xa0", " ")).strip()


class FdocScraper(StaticCrawler):
    """fdoc医療（内科・眼科）スクレイパー

    起点 url の診療科目クエリ (+ 内科) × 47 都道府県の一覧を rel=next で辿り、
    医院詳細を 1 件取得するごとに yield する。
    """

    # Chrome / Firefox の UA は 403(「ご利用のWEBブラウザでは表示できません」)。Safari UA は 200。
    USER_AGENT = (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
        "(KHTML, like Gecko) Version/17.0 Safari/605.1.15"
    )
    DELAY = 2.0  # 低負荷指定のため全リクエスト間に十分な待機
    ITEM_DELAY = 0  # 待機はページ取得側 (DELAY) に寄せる
    EXTRA_COLUMNS = [
        "掲載媒体名",
        "診療科目",
        "最寄り駅",
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        seen: set[str] = set()
        for list_url in self._list_urls(url):
            self.logger.info("一覧を巡回します: %s", list_url)
            for detail_url in self._iter_list(list_url):
                if detail_url in seen:
                    continue
                seen.add(detail_url)
                item = self._scrape_detail(detail_url)
                if item:
                    yield item

    @staticmethod
    def _list_urls(url: str) -> list[str]:
        """起点 url の診療科目クエリを先頭に、備考指定の科目 × 47 都道府県の一覧 URL を返す。"""
        base_q = [(k, v) for k, v in parse_qsl(urlparse(url).query) if k != "page"]
        subjects: list[str] = [k for k, _ in base_q if k.startswith("medical_subjects")]
        for p in SUBJECT_PARAMS:
            if p not in subjects:
                subjects.append(p)
        others = [(k, v) for k, v in base_q if not k.startswith("medical_subjects")]
        out = []
        for subj in subjects:
            q = urlencode(others + [(subj, "1")])
            for code in PREF_CODES:
                out.append(urljoin(url, f"/clinic/list/index/rgid/{code}/") + f"?{q}")
        return out

    def _iter_list(self, list_url: str) -> Generator[str, None, None]:
        """一覧を rel=next で辿り詳細 URL を都度返す。"""
        current = list_url
        visited: set[str] = set()
        for _ in range(MAX_PAGES_PER_LIST):
            if not current or current in visited:
                return
            visited.add(current)
            soup = self.get_soup(current)
            if soup is None:
                return
            found = 0
            for li in soup.select("li.list-SearchList_Item[data-catalogid]"):
                a = li.select_one("a[href*='/clinic/detail/index/id/']")
                if not a:
                    continue
                full = urljoin(current, a["href"]).split("?")[0].split("#")[0]
                if _DETAIL_RE.search(full):
                    found += 1
                    yield full
            if not found:
                return
            next_el = soup.select_one("link[rel='next'], a[rel='next']")
            next_href = next_el.get("href") if next_el else None
            current = urljoin(current, next_href) if next_href else None

    def _scrape_detail(self, url: str) -> dict | None:
        soup = self.get_soup(url)
        if soup is None:
            return None

        # 基本情報テーブル (th/td)。診療時間グリッド内の th.head / th.label は除外
        rows: dict[str, object] = {}
        for th in soup.select("th:not(.head):not(.label)"):
            label = _clean(th.get_text())
            td = th.find_next_sibling("td")
            if label and td is not None and label not in rows:
                rows[label] = td

        name = _clean(rows["医院名"].get_text(" ")) if rows.get("医院名") is not None else ""
        if not name:
            h = soup.select_one("h1")
            name = _clean(h.get_text(" ")) if h else ""
        if not name:
            return None

        addr = ""
        if rows.get("住所") is not None:
            addr = re.sub(r"\s*地図$", "", _clean(rows["住所"].get_text(" ")))
        m = _PREF_RE.match(addr)
        pref = m.group(1) if m else ""

        # 『基本情報』の電話番号欄のみ。050 (自動応答/転送番号) は採用しない
        tel = ""
        if rows.get("電話番号") is not None:
            for cand in _TEL_RE.findall(rows["電話番号"].get_text(" ")):
                if not re.sub(r"\D", "", cand).startswith("050"):
                    tel = cand
                    break

        subjects: list[str] = []
        if rows.get("診療科目") is not None:
            subjects = [s for s in _clean(rows["診療科目"].get_text(" ")).split(" ") if s]

        station = ""
        if rows.get("アクセス") is not None:
            li = rows["アクセス"].select_one("ul.detail-InfomationAccess li")
            if li:
                station = _clean(li.get_text(" "))

        hours, holiday = "", ""
        td = rows.get("診療時間・休診日")
        if td is not None:
            hours = self._hours(td)
            title = td.select_one(".detail-Consultation_NoteTitle")
            if title and "休診日" in title.get_text():
                texts = [_clean(p.get_text(" ")) for p in td.select(".detail-Consultation_NoteText")
                         if not p.select_one(".holiday")]
                holiday = " ".join(t for t in texts if t)

        return {
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.ADDR: addr,
            Schema.TEL: tel,
            Schema.TIME: hours,
            Schema.HOLIDAY: holiday,
            Schema.CAT_SITE: "/".join(subjects),
            Schema.URL: url,
            "掲載媒体名": "fdoc",
            "診療科目": "/".join(subjects),
            "最寄り駅": station,
        }

    @staticmethod
    def _hours(td) -> str:
        """診療時間グリッド (時間帯×曜日, ●=診療) を「月 9:00～12:30,15:00～18:30 / 火 ...」に整形。"""
        table = td.select_one("table.business-day-table")
        if table is None:
            return ""
        trs = table.select("tr")
        if not trs:
            return ""
        heads = [_clean(th.get_text()) for th in trs[0].select("th")][1:]
        per_day: dict[str, list[str]] = {d: [] for d in heads}
        for tr in trs[1:]:
            label_th = tr.select_one("th")
            if not label_th:
                continue
            slot = _clean(label_th.get_text())
            for day, cell in zip(heads, tr.select("td")):
                if "●" in cell.get_text() and slot not in per_day[day]:
                    per_day[day].append(slot)
        parts = [f"{d} {','.join(per_day[d])}" for d in heads if per_day.get(d)]
        return " / ".join(parts)


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO)
    FdocScraper().execute("https://fdoc.jp/clinic/list/index/?medical_subjects41=1")
