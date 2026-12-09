"""
コンカフェ協会 (concafekyokai.com) — 全国のコンセプトカフェ（コンカフェ）店舗スクレイパー

取得対象:
    - 全国の掲載店舗 全件 (2026-12 時点 5,292 件 = sitemap shops.xml の件数と一致)。

取得フロー:
    1. ルート URL (/shop/search) を ?page=N で巡回 (20 件/ページ, 約 265 ページ)。
       カード article.list_article から店舗 ID と一覧表示の「特徴」ラベルを得る。
    2. ジャンル (genre[0]=1〜13) と特徴 (features[]=has_coupon 等 7 種) は詳細ページに
       表示されないため、絞り込み検索結果の店舗 ID と突合して付与する。
       絞り込み結果は全体一覧と同じ並び順の「部分列」であることを確認済みなので、
       各絞り込み一覧をストリームとして必要な分だけ先読みするマージ結合で判定する
       (全件の事前収集をせず、1 件目を十数リクエストで yield できる)。
    3. 詳細 /shop/{ID} を取得して即 yield。PREMIUM 店舗のみ /shop/{ID}/system (曜日別
       営業時間・料金) と /shop/{ID}/jobs (求人有無) を追加取得する。
       ※ STANDARD 店舗の /system /jobs は詳細へ 302 されるため取得しない (求人は無)。
       口コミ評価/件数は /shop/{ID}/reviews から取得する (STANDARD 店舗も口コミ可)。
    4. 最後に sitemap (/storage/sitemaps/shops.xml) と照合し、一覧巡回中の並び替わり等で
       取りこぼした店舗を補完取得する (この補完分はジャンル/特徴タグ不明のため空)。

備考 (取得方針):
    - 店舗紹介文・口コミ本文は長文の自由記述のため保存しない (依頼者指示 + 著作権リスク)。
    - 電話番号はダミー値 (000-0000-0000 等) もそのまま出力する (依頼者指示)。
    - 料金・決済方法が「店舗へお問い合わせください」のプレースホルダの場合は空文字。
    - 詳細ページの RECRUIT 欄は求人が無くても PREMIUM 店に常時表示されるため、
      求人掲載有無は /jobs の「求人情報がありません」で判定する。
    - robots.txt の Disallow (/manage/ /admin/ /cast/mypage/ /fan/mypage/ /worker/
      /*searched_at=) には一切アクセスしない。アクセス間隔 1 秒以上 (DELAY=1.2)。
    - 利用規約 (基本規約 第10条(3)) は「営利を目的とした情報収集」を禁止事項に挙げているが、
      スクレイピング/クローリングの明示的禁止条項は無い。

実行方法:
    python scripts/sites/nightlife/concafekyokai_2.py
    docker compose exec worker python /app/bin/run_flow.py --site-id concafekyokai_2
"""

import json
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema

_GENRES = [
    (1, "メイド"), (2, "アイドル"), (3, "ゴスロリ"), (4, "プリンセス"), (5, "悪魔・天使系"),
    (6, "学園系"), (7, "男装"), (8, "チャイナ"), (9, "ナース"), (10, "ポリス"),
    (11, "巫女・和装"), (12, "シーシャ"), (13, "その他"),
]
_FEATURES = [
    ("has_coupon", "クーポンあり"), ("has_karaoke", "カラオケあり"),
    ("accepts_card", "カードが使える"), ("has_parking", "駐車場が近くにあり"),
    ("open_sunday", "日曜営業あり"), ("is_new", "ニューオープン"),
    ("is_non_smoking", "禁煙店"),
]

_SHOP_ID_RE = re.compile(r"/shop/(\d+)/?$")
_PREF_RE = re.compile(
    r"^(北海道|東京都|(?:京都|大阪)府|"
    r"(?:青森|岩手|宮城|秋田|山形|福島|茨城|栃木|群馬|埼玉|千葉|神奈川|新潟|富山|石川|福井|山梨|長野|"
    r"岐阜|静岡|愛知|三重|滋賀|兵庫|奈良|和歌山|鳥取|島根|岡山|広島|山口|徳島|香川|愛媛|高知|福岡|"
    r"佐賀|長崎|熊本|大分|宮崎|鹿児島|沖縄)県)"
)
_CITY_RE = re.compile(
    r"^(.+?郡.+?[町村]|(?:札幌|仙台|さいたま|千葉|横浜|川崎|相模原|新潟|静岡|浜松|名古屋|京都|大阪|堺|"
    r"神戸|岡山|広島|北九州|福岡|熊本)市.+?区|.+?[市区町村])"
)
_DAY_KEYS = {
    "月": Schema.TIME_MON, "火": Schema.TIME_TUE, "水": Schema.TIME_WED, "木": Schema.TIME_THU,
    "金": Schema.TIME_FRI, "土": Schema.TIME_SAT, "日": Schema.TIME_SUN,
}
_DAY_LINE_RE = re.compile(r"^(月|火|水|木|金|土|日|祝)\s*[:：]?\s*(.*)$")
_PENDING_RE = re.compile(r"お問い合わせください|登録されていません|情報がありません")


def _txt(el) -> str:
    return re.sub(r"\s+", " ", el.get_text(" ", strip=True)).strip() if el else ""


class _FilterStream:
    """絞り込み検索結果 (全体一覧の部分列) を必要な分だけ先読みするストリーム。"""

    def __init__(self, crawler, base_url: str, query: str, label: str):
        self.crawler = crawler
        self.base_url = base_url
        self.query = query
        self.label = label
        self.buffer: list[str] = []
        self.next_page = 1
        self.exhausted = False

    def _fill(self) -> None:
        if self.exhausted:
            return
        sep = "&" if "?" in self.base_url else "?"
        page_url = f"{self.base_url}{sep}{self.query}"
        if self.next_page > 1:
            page_url += f"&page={self.next_page}"
        soup = self.crawler.get_soup(page_url)
        self.next_page += 1
        ids = self.crawler._card_ids(soup) if soup else []
        if not ids:
            self.exhausted = True
            return
        self.buffer.extend(i for i, _ in ids)

    def contains(self, shop_id: str, processed: set) -> bool:
        """shop_id がこの絞り込み結果に含まれるか (全体一覧の処理順で呼ぶこと)。"""
        while True:
            if not self.buffer:
                self._fill()
                if not self.buffer:
                    return False
            head = self.buffer[0]
            if head == shop_id:
                self.buffer.pop(0)
                return True
            if head not in processed:
                # 全体一覧でまだ現れていない店舗 = shop_id より後ろ → 非該当
                return False
            # 既に処理済み (並び替わり等) の店舗は読み捨てる
            self.buffer.pop(0)


class Concafekyokai2(StaticCrawler):
    """コンカフェ協会 スクレイパー"""

    DELAY = 1.2
    CONTINUE_ON_ERROR = True
    EXTRA_COLUMNS = [
        "市区町村",
        "その他SNS",
        "特徴タグ",
        "一覧表示特徴",
        "基本料金",
        "セット料金",
        "ドリンク料金",
        "営業時間(祝)",
        "PREMIUM掲載",
        "求人掲載有無",
        "クーポン有無",
        "イベント有無",
        "GoogleマップURL",
    ]

    # ------------------------------------------------------------------ list
    @staticmethod
    def _card_ids(soup) -> list[tuple[str, str]]:
        """一覧ページのカードから (店舗ID, 一覧表示の特徴ラベル) を順序付きで返す。"""
        out, seen = [], set()
        for card in soup.select("article.list_article"):
            sid = ""
            for a in card.select("a[href]"):
                m = _SHOP_ID_RE.search(a["href"])
                if m:
                    sid = m.group(1)
                    break
            if not sid or sid in seen:
                continue
            seen.add(sid)
            label = ""
            for ul in card.select("ul.list_article_memo"):
                if _txt(ul.select_one(".list_article_memo_left")) == "特徴":
                    label = _txt(ul.select_one(".list_article_memo_right"))
            if label == "未設定":
                label = ""
            out.append((sid, label))
        return out

    def parse(self, url: str):
        genre_streams = [
            _FilterStream(self, url, f"genre%5B0%5D={gid}", name) for gid, name in _GENRES
        ]
        feature_streams = [
            _FilterStream(self, url, f"features%5B%5D={key}", name) for key, name in _FEATURES
        ]
        processed: set[str] = set()

        page = 1
        while True:
            sep = "&" if "?" in url else "?"
            page_url = url if page == 1 else f"{url}{sep}page={page}"
            soup = self.get_soup(page_url)
            if soup is None:
                break
            if page == 1:
                m = re.search(r"全国\s*(\d+)\s*件", soup.get_text(" ", strip=True))
                if m:
                    self.total_items = int(m.group(1))
            cards = self._card_ids(soup)
            if not cards:
                break
            for sid, label in cards:
                if sid in processed:
                    continue
                processed.add(sid)
                genres = [s.label for s in genre_streams if s.contains(sid, processed)]
                features = [s.label for s in feature_streams if s.contains(sid, processed)]
                item = self._scrape_shop(urljoin(url, f"/shop/{sid}"), genres, features, label)
                if item:
                    yield item
            page += 1

        # sitemap と照合して取りこぼしを補完 (ジャンル/特徴タグは不明のため空)
        sm = self.get_soup(urljoin(url, "/storage/sitemaps/shops.xml"))
        if sm is None:
            return
        for loc in sm.find_all("loc"):
            m = _SHOP_ID_RE.search(loc.get_text(strip=True))
            if not m or m.group(1) in processed:
                continue
            processed.add(m.group(1))
            item = self._scrape_shop(urljoin(url, f"/shop/{m.group(1)}"), None, None, "")
            if item:
                yield item

    # ---------------------------------------------------------------- detail
    def _scrape_shop(self, detail_url, genres, features, list_label):
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        info = {}
        for ul in soup.select("ul.system"):
            left = ul.select_one("li.system_left")
            right = ul.select_one("li.system_right")
            if left and right:
                info.setdefault(_txt(left), right)

        name = _txt(info.get("店舗名"))
        if not name:
            h1 = soup.select_one("h1.shop_info")
            if h1:
                for b in h1.select("span"):
                    b.extract()
                name = _txt(h1)
        if not name:
            return None

        ld = {}
        for sc in soup.select('script[type="application/ld+json"]'):
            try:
                data = json.loads(sc.string or "")
            except (ValueError, TypeError):
                continue
            if isinstance(data, dict) and data.get("@type") == "CafeOrCoffeeShop":
                ld = data
                break

        # 住所
        raw_addr = _txt(info.get("住所"))
        post = ""
        m = re.match(r"〒?\s*(\d{3}-?\d{4})\s*(.*)$", raw_addr)
        if m:
            post, raw_addr = m.group(1), m.group(2).strip()
        if not post:
            post = (ld.get("address") or {}).get("postalCode", "")
        pref, addr, city = "", raw_addr, ""
        pm = _PREF_RE.match(raw_addr)
        if pm:
            pref, addr = pm.group(1), raw_addr[pm.end():].strip()
        elif (ld.get("address") or {}).get("addressRegion"):
            pref = ld["address"]["addressRegion"]
        cm = _CITY_RE.match(addr)
        if cm:
            city = cm.group(1)

        # 電話 (ダミー番号もそのまま)
        tel = _txt(info.get("電話番号"))
        if not tel:
            a = soup.select_one('h1.shop_info ~ p.shop_info a[href^="tel:"], a[href^="tel:"]')
            tel = _txt(a) if a else (ld.get("telephone") or "")

        # SNS・公式サイト
        sns = {"x": "", "instagram": "", "tiktok": "", "line": "", "hp": ""}
        others = []
        for a in soup.select("a.shop_official, a.shop_detail_sidebar_link"):
            href = (a.get("href") or "").strip()
            if not href:
                continue
            cls = " ".join(a.get("class", []))
            low = href.lower()
            if re.search(r"\bx\b", cls) or "twitter.com" in low or "//x.com" in low:
                key = "x"
            elif "instagram" in cls or "instagram.com" in low:
                key = "instagram"
            elif "tiktok" in cls or "tiktok.com" in low:
                key = "tiktok"
            elif "line" in cls.split() or "line.me" in low or "lin.ee" in low:
                key = "line"
            elif re.search(r"facebook|youtube|threads|bsky|note\.com|ameblo|lit\.link|linktr", low):
                if href not in others:
                    others.append(href)
                continue
            else:
                key = "hp"
            if not sns[key]:
                sns[key] = href

        # 営業時間 (詳細の INFORMATION 欄。PREMIUM は /system の HOURS 表を優先)
        hours = self._parse_hours_lines(info.get("営業時間"))
        premium = bool(soup.select_one("span.plan-badge-premium"))
        system_soup = None
        if premium:
            system_soup = self.get_soup(f"{detail_url}/system")
            if system_soup is not None:
                sys_hours = self._parse_system_hours(system_soup)
                if sys_hours:
                    hours = sys_hours

        # 料金・決済 (詳細 SYSTEM 欄、空なら /system)
        prices = self._parse_prices(soup)
        if system_soup is not None and not any(prices.values()):
            prices = self._parse_prices(system_soup)

        # 求人 (PREMIUM のみ /jobs が存在。STANDARD は詳細へリダイレクト)
        jobs = "無"
        if premium:
            jsoup = self.get_soup(f"{detail_url}/jobs")
            if jsoup is not None:
                jt = jsoup.get_text(" ", strip=True)
                if "RECRUIT" in jt and "求人情報がありません" not in jt:
                    jobs = "有"

        # 口コミ評価 / 件数
        score, count = "", ""
        rsoup = self.get_soup(f"{detail_url}/reviews")
        if rsoup is not None:
            rt = rsoup.get_text(" ", strip=True)
            rm = re.search(r"評価\s*([\d.]+)[\s★☆]*[（(]\s*(\d+)\s*件\s*[）)]", rt)
            if rm:
                score, count = rm.group(1), rm.group(2)

        headings = " ".join(_txt(h) for h in soup.select("h2.system"))
        event = "有" if "EVENT" in headings else "無"

        gmap = ""
        ga = soup.select_one('a[href*="maps.google"], a[href*="google.com/maps"], a[href*="goo.gl/maps"]')
        if ga:
            gmap = ga["href"]
        elif ld.get("hasMap"):
            gmap = ld["hasMap"]

        item = {
            Schema.NAME: name,
            Schema.POST_CODE: post,
            Schema.PREF: pref,
            Schema.ADDR: addr,
            Schema.TEL: tel,
            Schema.HP: sns["hp"],
            Schema.X: sns["x"],
            Schema.INSTA: sns["instagram"],
            Schema.TIKTOK: sns["tiktok"],
            Schema.LINE: sns["line"],
            Schema.CAT_SITE: "/".join(genres) if genres else "",
            Schema.PAYMENTS: prices.get("決済方法", ""),
            Schema.SCORES: score,
            Schema.REV_SCR: count,
            Schema.URL: detail_url,
            "市区町村": city,
            "その他SNS": " ".join(others),
            "特徴タグ": "/".join(features) if features else "",
            "一覧表示特徴": list_label,
            "基本料金": prices.get("基本料金", ""),
            "セット料金": prices.get("セット料金", ""),
            "ドリンク料金": prices.get("ドリンク", ""),
            "営業時間(祝)": hours.get("祝", ""),
            "PREMIUM掲載": "有" if premium else "無",
            "求人掲載有無": jobs,
            "クーポン有無": ("有" if "クーポンあり" in features else "無") if features is not None else "",
            "イベント有無": event,
            "GoogleマップURL": gmap,
        }
        for day, key in _DAY_KEYS.items():
            item[key] = hours.get(day, "")
        return item

    @staticmethod
    def _parse_hours_lines(el) -> dict:
        out = {}
        if el is None:
            return out
        for line in el.get_text("\n", strip=True).split("\n"):
            m = _DAY_LINE_RE.match(re.sub(r"\s+", " ", line).strip())
            if m and m.group(2):
                out[m.group(1)] = m.group(2).strip()
        # 「月:」と時間が別ノードで改行分割されたケース
        if not out:
            text = re.sub(r"\s+", " ", el.get_text(" ", strip=True))
            for m in re.finditer(r"(月|火|水|木|金|土|日|祝)\s*[:：]\s*(.+?)(?=\s(?:月|火|水|木|金|土|日|祝)\s*[:：]|$)", text):
                out[m.group(1)] = m.group(2).strip()
        return out

    @staticmethod
    def _parse_system_hours(soup) -> dict:
        out = {}
        for h2 in soup.select("h2.system"):
            if "HOURS" not in _txt(h2):
                continue
            box = h2.find_parent("article") or h2.parent
            for ul in box.select("ul.system"):
                left, right = ul.select_one("li.system_left"), ul.select_one("li.system_right")
                day = _txt(left)
                if day in _DAY_KEYS or day == "祝":
                    out[day] = _txt(right)
        return out

    @staticmethod
    def _parse_prices(soup) -> dict:
        out = {}
        for art in soup.select("article.system_grid"):
            h4 = art.select_one("h4")
            if not h4:
                continue
            key = _txt(h4)
            vals = [
                _txt(c) for c in art.find_all(recursive=False)
                if c is not h4 and "shop-information-pending" not in (c.get("class") or [])
            ]
            val = " ".join(v for v in vals if v and not _PENDING_RE.search(v))
            out.setdefault(key, val[:200])
        label = soup.find("p", class_="system_grid_grid", string=re.compile("決済方法"))
        if label:
            vals = []
            for sib in label.find_next_siblings():
                if sib.name == "p" and "system_grid_grid" in (sib.get("class") or []):
                    break
                t = _txt(sib)
                if t and not _PENDING_RE.search(t):
                    vals.append(t)
            out["決済方法"] = " ".join(vals)[:200]
        return out


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = Concafekyokai2()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://concafekyokai.com/shop/search")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
