"""
遺品整理エージェント (ihinseiri-agent.com) — 関西 6 府県 掲載業者スクレイパー (ihinseiri_agent_2)

対象サイト: https://www.ihinseiri-agent.com/area/

取得対象:
    - 備考指定の 6 府県 (滋賀・京都・大阪・兵庫・奈良・和歌山) に掲載された業者
      ※ 九州・中国 11 府県版は ihinseiri_agent.py (別 site_id)
    - 取得項目: 名称 / 都道府県 / 郵便番号 / 住所 / TEL / HP / 対応サービス / 対応エリア / 抽出先URL

取得フロー:
    1. 引数 url (/area/) から県別一覧 /location/{slug}/ を導出
       (/area/{slug}/ は県別一覧として存在しない)
    2. 一覧 div.postList article.media h1.media-heading a から詳細 URL、a.next (/page/N/) でページ送り
    3. 詳細を 1 件取得するごとに即 yield。複数府県に掲載された業者は URL で重複除外
    4. 所在地の都道府県が判明し 6 府県外の場合は除外 (所在地不明なら掲載府県を採用)

注意:
    - 詳細は記事型。基本情報は table (th/td) か「ラベル\n：値」段落の混在
    - 滋賀・和歌山は 2026-12 時点で掲載 0 件
    - 紹介文・口コミ等の自由記述は著作権リスクのため取得しない

実行方法:
    python scripts/sites/service/ihinseiri_agent_2.py
    docker compose exec worker python /app/bin/run_flow.py --site-id ihinseiri_agent_2
"""

import re
import sys
from pathlib import Path
from typing import Generator
from urllib.parse import urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema


# 備考で指定された 6 府県 (location タクソノミのスラッグ → 都道府県名)
_TARGET_PREFS = {
    "shiga": "滋賀県",
    "kyoto": "京都府",
    "osaka": "大阪府",
    "hyogo": "兵庫県",
    "nara": "奈良県",
    "wakayama": "和歌山県",
}

_ADDR_LABELS = ["所在地", "住所", "本社所在地", "本社", "所在地（本社）", "事務所所在地"]
_SERVICE_LABELS = ["対応サービス", "主なサービス", "サービス内容", "主なサービス内容", "対応業務", "業務内容"]
_AREA_LABELS = ["対応エリア", "対応地域", "対応可能エリア", "出張エリア", "サービスエリア"]
_ADDR_LABEL_RE = re.compile(r"(所在地|住所|本社|支社|支店|営業所|事務所|拠点|店舗)$")
_PREF_RE = re.compile(r"^(北海道|東京都|京都府|大阪府|.{2,3}県)")
_ZIP_RE = re.compile(r"〒?\s*(\d{3})[-‐－ー―]?(\d{4})")


_MAX_PAGES = 50

_PHONE_RE = re.compile(
    r"(?<![\d-])(0\d{1,4}[-‐－ー―(（]\d{1,4}[-‐－ー―)）]\d{2,4}|0\d{9,10})(?![\d-])"
)
_URL_RE = re.compile(r"https?://[^\s　「」、。()（）<>]+")

_NAME_LABELS = ["会社名", "業者名", "サービス名", "屋号", "店舗名", "事業者名", "商号", "運営会社", "運営会社名"]
_REP_LABELS = ["代表者", "代表者名", "代表取締役", "代表"]
_HP_LABELS = ["公式サイト", "公式ホームページ", "ホームページ", "URL", "HP", "Webサイト", "WEBサイト", "運営サイト"]
_TEL_LABEL_RE = re.compile(r"(電話番号|^TEL$|^電話$|フリーダイヤル|^Tel$|^ＴＥＬ$)")

_EXCLUDED_HOSTS = (
    "ihinseiri-agent.com", "twitter.com", "x.com", "facebook.com", "instagram.com",
    "line.me", "lin.ee", "youtube.com", "tiktok.com", "google.com", "goo.gl",
    "hatena.ne.jp", "bsky.app", "threads.net", "form-mailer.jp",
)


def _norm_label(text: str) -> str:
    return re.sub(r"[\s　:：]+$", "", text.strip())


def _struct_pairs(body) -> list:
    """表 (table th/td・dl dt/dd) から (ラベル, 値テキスト, 値に含まれる href リスト) を抽出する。"""
    pairs = []
    for tr in body.select("table tr"):
        cells = tr.find_all(["th", "td"], recursive=False)
        if len(cells) >= 2:
            pairs.append((
                _norm_label(cells[0].get_text(" ", strip=True)),
                cells[1].get_text(" ", strip=True),
                [a.get("href", "") for a in cells[1].select("a[href]")],
            ))
    for dl in body.select("dl"):
        for dt in dl.find_all("dt"):
            dd = dt.find_next_sibling("dd")
            if dd:
                pairs.append((_norm_label(dt.get_text(" ", strip=True)), dd.get_text(" ", strip=True),
                              [a.get("href", "") for a in dd.select("a[href]")]))
    return pairs


def _extract_pairs(body) -> list:
    """表のペア + 段落テキスト形式のペアを出現順に抽出する。"""
    pairs = _struct_pairs(body)
    # 段落テキスト形式: 「ラベル：値」または「ラベル」の次行に「：値」/「値」
    lines = [l.strip() for l in body.get_text("\n", strip=True).split("\n") if l.strip()]
    for i, line in enumerate(lines):
        m = re.match(r"^([^：:]{1,12})[：:]\s*(.*)$", line)
        if m and m.group(2):
            pairs.append((_norm_label(m.group(1)), m.group(2).strip(), []))
            continue
        label = _norm_label(line)
        if 1 <= len(label) <= 12 and i + 1 < len(lines):
            value = re.sub(r"^[：:]\s*", "", lines[i + 1]).strip()
            if value:
                pairs.append((label, value, []))
    return pairs


def _lookup2(struct: list, pairs: list, labels: list):
    """表 (table/dl) のペアを優先して照合し、無ければ段落テキストのペアから探す。"""
    v, hrefs = _lookup(struct, labels)
    return (v, hrefs) if v else _lookup(pairs, labels)


def _lookup(pairs: list, labels: list):
    for label in labels:
        for k, v, hrefs in pairs:
            if k == label:
                return v, hrefs
    return "", []


def _clean_phone(text: str) -> str:
    m = _PHONE_RE.search(text or "")
    if not m:
        return ""
    tel = re.sub(r"[‐－ー―(（)）]", "-", m.group(0))
    return tel if len(re.sub(r"\D", "", tel)) in (10, 11) else ""


def _is_external(href: str) -> bool:
    if not href.startswith("http"):
        return False
    host = urlparse(href).netloc.lower()
    return not any(host == h or host.endswith("." + h) for h in _EXCLUDED_HOSTS)


def _name_from_title(title: str) -> str:
    """記事タイトル (例: 「○○の口コミ・評判｜…」「宮崎市の遺品整理なら○○｜…」) から業者名を推定。"""
    head = re.split(r"[｜|]", title)[0].strip()
    head = re.sub(r"の口コミ.*$", "", head)
    if "なら" in head:
        head = head.rsplit("なら", 1)[1]
    return head.strip()


def _short(value: str, limit: int = 120) -> str:
    """構造化ラベル値のみ採用 (長文の自由記述は除外)。"""
    value = (value or "").strip()
    if not value or len(value) > limit or "。" in value:
        return ""
    return value


def _split_addr(raw: str):
    """所在地文字列 → (郵便番号, 都道府県, 市区町村以降)。"""
    raw = re.sub(r"\s+", " ", raw or "").strip()
    # 複数拠点併記 (「【本社】〒… 【関東支部】〒…」) は先頭拠点のみ、拠点注記は除去
    raw = re.sub(r"^【[^】]*】\s*", "", raw)
    raw = re.split(r"\s*(?:【|／|\s/\s)", raw)[0]
    raw = re.sub(r"[（(](本社|本店|事務所|営業所)[）)]$", "", raw).strip()
    zip_code = ""
    m = _ZIP_RE.match(raw)
    if m:
        zip_code = f"{m.group(1)}-{m.group(2)}"
        raw = raw[m.end():].strip()
    pref = ""
    m = _PREF_RE.match(raw)
    if m:
        pref = m.group(1)
        raw = raw[m.end():].strip()
    return zip_code, pref, raw


class IhinseiriAgent2Scraper(StaticCrawler):
    """遺品整理エージェント 掲載業者スクレイパー (関西 6 府県)"""

    DELAY = 3.0
    EXTRA_COLUMNS = ["対応サービス", "対応エリア"]

    def parse(self, url: str) -> Generator[dict, None, None]:
        seen = set()
        for slug, pref in _TARGET_PREFS.items():
            # 🔒 引数 url をルートに県別一覧を導出 (/area/ → /location/{slug}/)
            list_url = urljoin(url, f"/location/{slug}/")
            for _ in range(_MAX_PAGES):
                soup = self.get_soup(list_url)
                if soup is None:
                    self.logger.warning("一覧取得失敗: %s", list_url)
                    break
                links = soup.select("div.postList article.media h1.media-heading a[href]")
                self.logger.info("%s %s: %d 件", pref, list_url, len(links))
                for a in links:
                    detail_url = urljoin(list_url, a["href"])
                    if detail_url in seen:
                        continue
                    seen.add(detail_url)
                    item = self._parse_detail(detail_url, pref)
                    if item:
                        yield item
                nxt = soup.select_one("a.next[href]")
                if not nxt:
                    break
                list_url = urljoin(list_url, nxt["href"])

    def _parse_detail(self, detail_url: str, list_pref: str):
        soup = self.get_soup(detail_url)
        if soup is None:
            self.logger.warning("詳細取得失敗: %s", detail_url)
            return None
        body = soup.select_one(".entry-body") or soup.select_one("article")
        if body is None:
            return None
        pairs = _extract_pairs(body)
        struct = _struct_pairs(body)

        name, _ = _lookup2(struct, pairs, _NAME_LABELS)
        if not name or len(name) > 60:
            h1 = soup.select_one("h1.entry-title") or soup.select_one("h1")
            name = _name_from_title(h1.get_text(strip=True)) if h1 else ""

        # 表内で最初に出現する住所系ラベル (所在地/本社/○○支社/○○営業所 等) を採用
        addr_raw = ""
        for k, v, _ in struct:
            if (k in _ADDR_LABELS or _ADDR_LABEL_RE.search(k)) and _split_addr(v)[1]:
                addr_raw = v
                break
        if not addr_raw:
            addr_raw, _ = _lookup(pairs, _ADDR_LABELS)
        zip_code, addr_pref, addr = _split_addr(addr_raw)
        addr = _short(addr)
        if addr_pref and addr_pref not in _TARGET_PREFS.values():
            self.logger.info("対象外府県のため除外: %s (%s)", detail_url, addr_pref)
            return None
        pref = addr_pref or list_pref

        tel = ""
        for k, v, _ in pairs:
            if _TEL_LABEL_RE.search(k) and "FAX" not in k.upper():
                tel = _clean_phone(v)
                if tel:
                    break
        if not tel:
            for a in body.select('a[href^="tel:"]'):
                tel = _clean_phone(a.get_text(strip=True)) or _clean_phone(a["href"][4:])
                if tel:
                    break
        if not tel:
            for line in body.get_text("\n", strip=True).split("\n"):
                if "FAX" in line.upper():
                    continue
                tel = _clean_phone(line)
                if tel:
                    break

        hp = ""
        value, hrefs = _lookup2(struct, pairs, _HP_LABELS)
        for h in hrefs:
            if _is_external(h):
                hp = h
                break
        if not hp:
            m = _URL_RE.search(value)
            if m and _is_external(m.group(0)):
                hp = m.group(0)
        if not hp:
            for a in body.select("a[href]"):
                if _is_external(a["href"]):
                    hp = a["href"]
                    break
        hp = re.sub(r"[?&]utm_[^#]*$", "", hp)

        service, _ = _lookup2(struct, pairs, _SERVICE_LABELS)
        area, _ = _lookup2(struct, pairs, _AREA_LABELS)

        return {
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.POST_CODE: zip_code,
            Schema.ADDR: addr,
            Schema.TEL: tel,
            Schema.HP: hp,
            Schema.URL: detail_url,
            "対応サービス": _short(service, 200),
            "対応エリア": _short(area),
        }


if __name__ == "__main__":
    scraper = IhinseiriAgent2Scraper()
    scraper.execute("https://www.ihinseiri-agent.com/area/")
