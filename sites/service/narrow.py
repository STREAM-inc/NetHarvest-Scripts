# scripts/sites/service/narrow.py
"""
オーディションサイトnarrow（ナロー） 芸能事務所・プロダクション一覧

取得対象:
    - 募集ジャンルに「声優・ナレーター」「インフルエンサー」「ライバー」「Vtuber」の
      いずれかを含むプロダクション（一覧の wantedGenre[] OR 絞り込み + parse 内で再判定）

取得フロー:
    一覧 /production/searchList?wantedGenre[]=20&...&sort=1&page=N (20件/頁, 約472件)
      → 各カードの「募集ジャンル・特徴など」を取得
      → 詳細 /production/{id} の 会社情報テーブル(.information_table) と
        お問い合わせ先テーブル(.contact_table) を取得し即 yield

備考:
    - サーバー負荷配慮のため低速 (DELAY=3秒/件)。
    - メールアドレスは Cloudflare Email Obfuscation (data-cfemail) をデコードする。
    - プロダクション紹介 / 担当者メッセージ等の自由記述文は著作権リスクのため取得しない。

実行方法:
    python scripts/sites/service/narrow.py
    docker compose exec worker python /app/bin/run_flow.py --site-id narrow
"""

import re
import sys
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit, parse_qsl, urlencode

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema


# 一覧の wantedGenre[] 値: 20=声優・ナレーター, 22=インフルエンサー, 24=ライバー, 25=Vtuber
_TARGET_GENRE_IDS = ["20", "22", "24", "25"]
_TARGET_GENRES = {"声優・ナレーター", "インフルエンサー", "ライバー", "Vtuber"}
# 一覧カード「募集ジャンル・特徴など」のうち募集ジャンルに当たるラベル (それ以外は特徴)
_ALL_GENRES = {
    "タレント", "アイドル", "歌手", "アーティスト", "女優・俳優", "モデル", "司会・MC",
    "お笑い芸人", "ダンサー", "声優・ナレーター", "エキストラ", "インフルエンサー",
    "アンバサダー", "ライバー", "Vtuber",
}

_PREFS = (
    "北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|埼玉県|千葉県|"
    "東京都|神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|静岡県|愛知県|三重県|"
    "滋賀県|京都府|大阪府|兵庫県|奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|徳島県|"
    "香川県|愛媛県|高知県|福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県"
)
_PREF_RE = re.compile(rf"^({_PREFS})")
_ZIP_RE = re.compile(r"〒?\s*(\d{3})[-－ー‐]?(\d{4})")


def _decode_cfemail(encoded: str) -> str:
    try:
        key = int(encoded[:2], 16)
        return "".join(
            chr(int(encoded[i:i + 2], 16) ^ key) for i in range(2, len(encoded), 2)
        )
    except ValueError:
        return ""


def _split_address(raw: str) -> tuple[str, str, str]:
    """'〒102-0082 東京都千代田区…' → (郵便番号, 都道府県, 住所)"""
    text = re.sub(r"【Google Mapを見る】", "", raw or "")
    text = re.sub(r"\s+", " ", text).strip()
    zip_code = ""
    m = _ZIP_RE.search(text)
    if m:
        zip_code = f"{m.group(1)}-{m.group(2)}"
        text = (text[:m.start()] + text[m.end():]).strip()
    pref = ""
    m = _PREF_RE.match(text)
    if m:
        pref = m.group(1)
        text = text[m.end():].strip()
    return zip_code, pref, text


def _normalize_date(raw: str) -> str:
    """'2018年4月' → '2018-04', '1997年' → '1997', '2010年4月1日' → '2010-04-01'"""
    m = re.search(r"(\d{4})\s*年(?:\s*(\d{1,2})\s*月(?:\s*(\d{1,2})\s*日)?)?", raw or "")
    if not m:
        return (raw or "").strip()
    parts = [m.group(1)]
    if m.group(2):
        parts.append(f"{int(m.group(2)):02d}")
        if m.group(3):
            parts.append(f"{int(m.group(3)):02d}")
    return "-".join(parts)


class NarrowScraper(StaticCrawler):
    """オーディションサイトnarrow 芸能事務所・プロダクション スクレイパー"""

    DELAY = 3.0  # サーバー負荷が高いため低速
    EXTRA_COLUMNS = ["特徴", "所属者数", "FAX", "YouTubeアカウント", "公式SNS"]

    def _list_url(self, url: str, page: int) -> str:
        parts = urlsplit(url)
        query = [
            (k, v) for k, v in parse_qsl(parts.query)
            if k not in ("wantedGenre[]", "page", "sort")
        ]
        query += [("wantedGenre[]", g) for g in _TARGET_GENRE_IDS]
        query += [("sort", "1"), ("page", str(page))]  # sort=1: 新着順 (既定順は毎回変動する)
        return urlunsplit(parts._replace(query=urlencode(query)))

    def parse(self, url: str):
        seen: set[str] = set()
        page = 1
        while True:
            soup = self.get_soup(self._list_url(url, page))
            if soup is None:
                break
            if page == 1:
                m = re.search(r"表示件数：\s*([\d,]+)\s*件", soup.get_text())
                if m:
                    self.total_items = int(m.group(1).replace(",", ""))

            cards = soup.select("div.main ul > li > a.box_link[href]")
            if not cards:
                break

            new_count = 0
            for card in cards:
                href = card.get("href", "")
                if not re.search(r"/production/\d+$", href):
                    continue
                detail_url = urljoin(url, href)
                if detail_url in seen:
                    continue
                seen.add(detail_url)
                new_count += 1

                labels_el = card.select_one(".condition_area .box_text")
                labels = (
                    [x.strip() for x in labels_el.get_text(" ", strip=True).split("/")]
                    if labels_el else []
                )
                labels = [x for x in labels if x]
                genres = [x for x in labels if x in _ALL_GENRES]
                features = [x for x in labels if x not in _ALL_GENRES]
                # 備考: 対象ジャンルのいずれかを含む事務所のみ
                if not _TARGET_GENRES.intersection(genres):
                    continue

                title_el = card.select_one(".production_ttl")
                list_name = title_el.get_text(strip=True) if title_el else ""

                item = self._parse_detail(detail_url)
                if item is None:
                    continue
                if not item.get(Schema.NAME):
                    item[Schema.NAME] = list_name
                item[Schema.CAT_SITE] = " / ".join(genres)
                item["特徴"] = " / ".join(features)
                yield item

            if new_count == 0:
                break
            page += 1

    def _parse_detail(self, detail_url: str) -> dict | None:
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        info: dict[str, object] = {}
        for tr in soup.select(".information_table tr"):
            th, td = tr.find("th"), tr.find("td")
            if th and td:
                info.setdefault(th.get_text(strip=True), td)
        contact: dict[str, object] = {}
        for tr in soup.select(".contact_table tr"):
            th, td = tr.find("th"), tr.find("td")
            if th and td:
                contact.setdefault(th.get_text(strip=True), td)

        def text(d: dict, key: str) -> str:
            td = d.get(key)
            return td.get_text(" ", strip=True) if td is not None else ""

        name = text(info, "プロダクション名")
        if not name:
            h1 = soup.find("h1")
            name = h1.get_text(strip=True) if h1 else ""

        # 住所: 会社情報の所在地を優先し、都道府県欠落時はお問い合わせ先の住所で補完
        zip_code, pref, addr = _split_address(text(info, "所在地"))
        c_zip, c_pref, c_addr = _split_address(text(contact, "住所"))
        if not addr:
            zip_code, pref, addr = c_zip, c_pref, c_addr
        else:
            zip_code = zip_code or c_zip
            if not pref and c_pref:
                pref = c_pref

        tel = text(info, "TEL") or text(contact, "TEL")

        email = ""
        mail_td = contact.get("メールアドレス") or info.get("メールアドレス")
        if mail_td is not None:
            cf = mail_td.select_one("[data-cfemail]")
            if cf:
                email = _decode_cfemail(cf.get("data-cfemail", ""))
            else:
                a = mail_td.select_one('a[href^="mailto:"]')
                email = a["href"][7:] if a else mail_td.get_text(strip=True)
            if "@" not in email:
                email = ""

        hp = ""
        site_td = info.get("公式サイト")
        if site_td is not None:
            a = site_td.find("a", href=True)
            hp = a["href"] if a else site_td.get_text(strip=True)

        sns = {"x": "", "instagram": "", "facebook": "", "tiktok": "", "youtube": "", "line": ""}
        sns_all = []
        sns_td = info.get("公式SNS")
        if sns_td is not None:
            for a in sns_td.find_all("a", href=True):
                h = a["href"]
                sns_all.append(h)
                low = h.lower()
                for key, pat in (
                    ("x", r"(twitter\.com|//x\.com)"), ("instagram", r"instagram\.com"),
                    ("facebook", r"facebook\.com"), ("tiktok", r"tiktok\.com"),
                    ("youtube", r"youtube\.com|youtu\.be"), ("line", r"line\.me"),
                ):
                    if re.search(pat, low) and not sns[key]:
                        sns[key] = h

        return {
            Schema.NAME: name,
            Schema.TEL: tel,
            Schema.PREF: pref,
            Schema.POST_CODE: zip_code,
            Schema.ADDR: addr,
            Schema.REP_NM: text(info, "代表者"),
            Schema.OPEN_DATE: _normalize_date(text(info, "創立")),
            Schema.EMP_NUM: text(info, "スタッフ数"),
            Schema.LOB: text(info, "種別"),
            Schema.EMAIL: email,
            Schema.HP: hp,
            Schema.X: sns["x"],
            Schema.INSTA: sns["instagram"],
            Schema.FB: sns["facebook"],
            Schema.TIKTOK: sns["tiktok"],
            Schema.LINE: sns["line"],
            Schema.URL: detail_url,
            "所属者数": text(info, "所属者数"),
            "FAX": text(info, "FAX"),
            "YouTubeアカウント": sns["youtube"],
            "公式SNS": " ".join(sns_all),
        }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = NarrowScraper()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://narrow.jp/production/searchList")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
