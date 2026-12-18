"""
doda — 転職求人サイト doda（デューダ）スクレイパー

取得対象:
    - doda 全求人一覧 (JobSearchList.action) → 各求人詳細 (-tab__jd/) の会社概要と募集要項

取得フロー:
    [A] 本番サイト (画面ありの Chromium で取得)
        doda.jp は Akamai の Bot 対策で、requests やヘッドレスブラウザからのアクセスに
        応答しない (タイムアウト / ERR_HTTP2_PROTOCOL_ERROR)。画面ありのブラウザなら
        取得できるため、Linux (worker) では仮想ディスプレイ Xvfb を立てて
        headless=False の Chromium で取得する (2026-12 実測)。
        1. 一覧を ?page=N で 1 ページ目から最終ページまで巡回し、求人カードを集める
           (2026-12 時点のページャは ?page=N。パス形式の -page__N/ は 404 になる)。
           一覧を先に集め切るのは、数日かかる詳細取得の途中で一覧の並びがずれて
           求人を取りこぼすのを減らすため。
        2. 各求人の詳細ページ (-tab__jd/) を取得する。詳細が取れない場合は一覧カードの
           情報 (企業名/タイトル/勤務地/給与/事業 等) で出力する (取得ソース=live:list)
        3. 一覧の 1 ページ目が取れなければ [B] に切り替える
        取得した HTML はパースに使う部分だけに縮めて基盤の fetch キャッシュに残す
        (全件で数日かかるため、中断後の再実行で取得済みページを早送りできるようにする。
        ページ全体だとキャッシュの上限 2GB をすぐ超える)。
    [B] 本番サイトに届かない場合 (Common Crawl フォールバック)
        Common Crawl のインデックスから求人詳細ページを列挙し、
        WARC を Range 取得して同じパーサで解析する (カバー範囲は CC のクロール分のみ)。
    共通: 企業名 (h1) と会社概要 DL（事業概要/所在地/代表者/従業員数/資本金/設立/企業URL 等）、
          募集要項セクション（仕事内容/勤務地/勤務時間/雇用形態/給与/待遇/休日 等）を抽出

実行方法:
    python scripts/sites/jobs/doda.py
    python bin/run_flow.py --site-id doda
"""

import gzip
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Generator

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

import requests
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright

from src.framework.base import is_blank_html
from src.framework.dynamic import DynamicCrawler
from src.const.schema import Schema


JID_PATTERN = re.compile(r"j_jid__(\d+)")

PREF_PATTERN = re.compile(
    r"^(北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|"
    r"茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|神奈川県|"
    r"新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|"
    r"静岡県|愛知県|三重県|滋賀県|京都府|大阪府|兵庫県|"
    r"奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|"
    r"徳島県|香川県|愛媛県|高知県|福岡県|佐賀県|長崎県|"
    r"熊本県|大分県|宮崎県|鹿児島県|沖縄県)"
)

POSTAL_PATTERN = re.compile(r"〒?\s*(\d{3}-?\d{4})")

# 「代表取締役社長 山田 太郎」→ 役職 + 氏名 に分離
REP_PATTERN = re.compile(
    r"^\s*(代表取締役社長CEO|代表取締役会長|代表取締役社長|代表取締役|"
    r"代表執行役員社長|代表執行役|代表役員|取締役社長|会長兼社長|"
    r"社長|会長|代表者|代表|CEO)\s+(.+?)\s*$"
)

EMPLOYMENT_TAGS = {
    "正社員", "契約社員", "業務委託", "派遣社員", "紹介予定派遣",
    "アルバイト・パート", "アルバイト", "パート",
}

# 募集要項のうち出力に使う見出し (詳細ページの縮約でもこの見出しだけを残す)
SECTION_LABELS = (
    "仕事内容", "対象となる方", "勤務地", "勤務時間",
    "雇用形態", "給与", "待遇・福利厚生", "休日・休暇",
)

# 共通: 文字列の HTML エスケープと、テキストノードを " " でつなぐ処理
# (BeautifulSoup の get_text(" ") と同じ区切りになるようにする)
_JS_HELPERS = r"""
const esc = s => String(s ?? "").replace(/[&<>"]/g,
    c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
// 表示後に付け足される「続きを見る」「続きを読む」ボタンは本文ではないので除く
// (サーバーが返す HTML には無く、旧版の requests 取得の結果にも入っていなかった)
const texts = el => {
    if (!el) return "";
    el = el.cloneNode(true);
    el.querySelectorAll("button").forEach(b => {
        if (/^続きを(見る|読む)$/.test(b.textContent.trim())) b.remove();
    });
    const out = [];
    const w = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    while (w.nextNode()) out.push(w.currentNode.nodeValue);
    return out.join(" ");
};
"""

# 一覧ページを縮約する: 総件数 + 求人カードのうちパースに使う要素だけ
_JS_COMPACT_LIST = "() => {" + _JS_HELPERS + r"""
    const nd = document.querySelector("script#__NEXT_DATA__");
    const m = nd && (nd.textContent.match(/"initialJobCountData":\{"totalCount":(\d+)/)
                     || nd.textContent.match(/"totalCount":(\d+)/));
    const parts = [`<div id="nh-total" data-total="${m ? m[1] : ""}"></div>`];
    for (const a of document.querySelectorAll("article")) {
        const link = a.querySelector('a[href*="JobSearchDetail/j_jid"]');
        if (!link) continue;
        const h2 = a.querySelector(".jobCard-header__link h2");
        const p = a.querySelector(".jobCard-header__link p");
        const tags = [...a.querySelectorAll(".jobCard-tag")]
            .map(t => `<span class="jobCard-tag">${esc(t.textContent)}</span>`).join("");
        const infos = [...a.querySelectorAll("ul.jobCard-infoList > li dl.jobCard-info")].map(dl => {
            const t = dl.querySelector(".jobCard-info__title");
            const c = dl.querySelector(".jobCard-info__content");
            return t && c ? `<li><dl class="jobCard-info"><dt class="jobCard-info__title">${esc(t.textContent)}</dt>`
                + `<dd class="jobCard-info__content">${esc(c.textContent)}</dd></dl></li>` : "";
        }).join("");
        parts.push(`<article><div class="jobCard-header__link"><a href="${esc(link.getAttribute("href"))}">`
            + `<h2>${esc(h2 ? h2.textContent : "")}</h2><p>${esc(p ? p.textContent : "")}</p></a></div>`
            + `${tags}<ul class="jobCard-infoList">${infos}</ul></article>`);
    }
    return "<html><body>" + parts.join("") + "</body></html>";
}"""

# 詳細ページを縮約する: 企業名 h1 / 募集要項の対象見出し / 会社概要 DL / JobPosting のタイトル
_JS_COMPACT_DETAIL = "(labels) => {" + _JS_HELPERS + r"""
    const parts = [];
    const h1 = document.querySelector(
        "h1.jobSearchDetail-heading__title, h1[class*='jobSearchDetail-heading__title']");
    if (h1) parts.push(`<h1 class="jobSearchDetail-heading__title">${esc(h1.textContent)}</h1>`);
    for (const sec of document.querySelectorAll(".jobSearchDetail-sectionItem")) {
        const t = sec.querySelector("h3, h2");
        const title = t ? t.textContent.replace(/\s+/g, " ").trim() : "";
        if (!labels.includes(title)) continue;
        // 見出しを除いた本文 (パース側は「見出し + 本文」から先頭の見出しを外して使う)
        const body = sec.cloneNode(true);
        body.querySelector("h3, h2").remove();
        parts.push(`<div class="jobSearchDetail-sectionItem"><h3>${esc(title)}</h3>`
            + `<div>${esc(texts(body))}</div></div>`);
    }
    for (const dl of document.querySelectorAll("dl[class*='DescriptionList']")) {
        const dts = [...dl.querySelectorAll("dt")];
        const dds = [...dl.querySelectorAll("dd")];
        parts.push('<dl class="DescriptionList">' + dts.map((dt, i) =>
            `<dt>${esc(dt.textContent)}</dt><dd>${esc(texts(dds[i]))}</dd>`).join("") + "</dl>");
    }
    for (const sc of document.querySelectorAll('script[type="application/ld+json"]')) {
        try {
            const obj = JSON.parse(sc.textContent);
            if (obj && obj["@type"] === "JobPosting") {
                const ld = JSON.stringify({"@type": "JobPosting", "title": obj.title || ""});
                parts.push(`<script type="application/ld+json">${ld.replace(/</g, "\\u003c")}</script>`);
                break;
            }
        } catch (e) {}
    }
    return "<html><body>" + parts.join("") + "</body></html>";
}"""


# ---- 規約の取得条件 (sites.yml の terms_manual_approval, 2026-11-24 目視承認) ----
# - 事業概要は取得禁止 → 事業内容の列は常に空にする
# - 従業員数・資本金・売上高・平均年齢は値をそのまま出さず、規模の範囲で出す
#   (範囲の区切りは 2026-12-17 にメインオーナーが決定)
# 読み取れない値は範囲にできないので空にする (元の値は出力しない)
_YEN_UNITS = {"兆": 10**12, "億": 10**8, "憶": 10**8, "千万": 10**7, "百万": 10**6, "万": 10**4, "千": 10**3}
# 単位 (億・万など) 付きは「円」が無くても金額とみなす (「3億3000万」「117億」)。
# ただし外貨 (「4,698億米ドル」「100万USドル」) は円に直せないので読まない
_YEN_PATTERN = re.compile(
    # 単位の並びはアトミックグループにして、外貨の後戻り一致 (「1億2,000万米ドル」→「1億2,000」) を防ぐ
    r"(?>(?:\d[\d,，]*(?:\.\d+)?\s*(?:兆|億|憶|千万|百万|万|千)\s*)+(?:\d[\d,，]*\s*)?)(?:円)?"
    r"(?!\s*(?:米|US|ＵＳ|ドル|ﾄﾞﾙ|ユーロ|ポンド|元|ウォン|[A-Za-z]))"
    r"|\d[\d,，]*(?:\.\d+)?\s*円"
)
_YEN_PART = re.compile(r"(\d[\d,，]*(?:\.\d+)?)\s*(兆|億|憶|千万|百万|万|千)?")
# 「1万2000名」「1.2万人」のように「万」を使う書き方も読む
_EMP_PATTERN = re.compile(
    r"((?:\d[\d,，]*(?:\.\d+)?\s*万\s*)?\d[\d,，]*|\d[\d,，]*(?:\.\d+)?\s*万)\s*(?:名|人)"
    r"|^\s*(\d[\d,，]*)\s*$"
)
_AGE_PATTERN = re.compile(r"(\d{2}(?:\.\d+)?)\s*歳")

# (下限, ラベル) を小さい順に並べる。値が下限以上の最後の区分になる。
# 一番下の区分の下限未満 (従業員 0 人・資本金 0 円など) は空にする
EMP_RANGES = [
    (1, "1～4人"), (5, "5～9人"), (10, "10～19人"), (20, "20～29人"), (30, "30～49人"),
    (50, "50～99人"), (100, "100～299人"), (300, "300～999人"), (1000, "1000～4999人"),
    (5000, "5000人以上"),
]
CAP_RANGES = [
    (1, "1000万円未満"), (10**7, "1000万～3000万円未満"), (3 * 10**7, "3000万～5000万円未満"),
    (5 * 10**7, "5000万～1億円未満"), (10**8, "1億～3億円未満"), (3 * 10**8, "3億～10億円未満"),
    (10**9, "10億～100億円未満"), (10**10, "100億円以上"),
]
SALES_RANGES = [
    (1, "1億円未満"), (10**8, "1億～10億円未満"), (10**9, "10億～50億円未満"),
    (5 * 10**9, "50億～100億円未満"), (10**10, "100億～500億円未満"),
    (5 * 10**10, "500億～1000億円未満"), (10**11, "1000億～1兆円未満"), (10**12, "1兆円以上"),
]
AGE_RANGES = [
    (0, "25歳未満"), (25, "25～29歳"), (30, "30～34歳"), (35, "35～39歳"),
    (40, "40～44歳"), (45, "45～49歳"), (50, "50歳以上"),
]


def _to_range(value: float | None, ranges: list[tuple[float, str]]) -> str:
    if value is None or value < ranges[0][0]:
        return ""
    label = ""
    for lower, name in ranges:
        if value >= lower:
            label = name
    return label


def _num(s: str) -> float:
    return float(s.replace(",", "").replace("，", ""))


def _parse_yen(text: str) -> int | None:
    """「100億9918万4000円」「84,100百万円」等の最初の金額を円に直す (複数年度なら先頭)。"""
    m = _YEN_PATTERN.search(text or "")
    if not m:
        return None
    total = 0.0
    for num, unit in _YEN_PART.findall(m.group(0)):
        total += _num(num) * _YEN_UNITS.get(unit, 1)
    return int(total)


def _parse_employees(text: str) -> int | None:
    m = _EMP_PATTERN.search(text or "")
    if not m:
        return None
    total = 0.0
    for num, unit in _YEN_PART.findall(m.group(1) or m.group(2)):
        total += _num(num) * _YEN_UNITS.get(unit, 1)
    return int(total)


def _parse_age(text: str) -> float | None:
    m = _AGE_PATTERN.search(text or "")
    return _num(m.group(1)) if m else None


def _clean(s) -> str:
    if s is None:
        return ""
    return re.sub(r"\s+", " ", str(s)).strip()


class DodaScraper(DynamicCrawler):
    """doda（デューダ）求人スクレイパー"""

    # 実取得どうしの最小間隔 (秒)。キャッシュの早送り中は待たない
    REQUEST_INTERVAL = 1.0
    DELAY = 0.0
    TIMEOUT = 30
    # 一覧の 1 ページあたりの件数 (総件数からページ数を求めるのに使う)
    PER_PAGE = 50

    # ---- 画面ありブラウザの設定 ----
    NAV_TIMEOUT_MS = 30_000
    # 1 ページの取得を試す回数と、失敗したときの待ち秒数 (回数に比例して延ばす)。
    # 詳細は件数が多く、遮断中に 1 件ずつ長く待たないよう少なめにする
    FETCH_ATTEMPTS = {"list": 3, "detail": 2}
    RETRY_WAIT = 10.0
    # 掲載終了の求人の詳細は 410、存在しないページは 404。取得失敗には数えない
    NOT_FOUND_STATUSES = (404, 410)
    # 詳細ページの取得失敗がこの回数続いたら、ブラウザを起動し直して待つ
    DETAIL_FAIL_LIMIT = 10
    BROWSER_RESTART_WAIT = 300.0
    # ブラウザの起動し直しがこの回数を超えたら、以降は一覧の情報だけで出力する
    BROWSER_RESTART_LIMIT = 5
    # 同じ Cookie で約 200 件を超えると、doda が 1 件ごとに約 6 秒待たせる (2026-12-18 実測)。
    # その手前で Cookie を作り直す (ブラウザの記録を新しくする) 件数
    SESSION_REFRESH_EVERY = 150
    # fetch キャッシュのキーに含める版。縮約の形を変えたら上げる (古いキャッシュを使わない)
    CACHE_VARIANT = "doda-compact-v1"
    XVFB_DISPLAYS = range(90, 120)

    # ---- Common Crawl フォールバックの設定 ----
    CC_FALLBACK = True
    CC_COLLINFO_URL = "https://index.commoncrawl.org/collinfo.json"
    CC_INDEX_URL = "https://index.commoncrawl.org/{collection}-index"
    CC_DATA_URL = "https://data.commoncrawl.org/{filename}"
    CC_MAX_COLLECTIONS = 12
    CC_INDEX_LIMIT = 5000

    EXTRA_COLUMNS = [
        "求人ID",
        "求人タイトル",
        "雇用形態",
        "勤務地",
        "勤務時間",
        "給与",
        "仕事内容",
        "対象となる方",
        "待遇・福利厚生",
        "休日・休暇",
        "売上高",
        "平均年齢",
        "取得ソース",
    ]

    def parse(self, url: str) -> Generator[dict, None, None]:
        seen_ids: set[str] = set()

        first = self._get_compact(self._page_url(url, 1), "list")
        if first is not None and first.select("article"):
            self.logger.info("本番サイトから取得します (画面ありブラウザ): %s", url)
            live_count = 0
            for item in self._crawl_live(url, first, seen_ids):
                live_count += 1
                yield item
            if live_count:
                return
            self.logger.warning("本番サイトから 1 件も取得できませんでした。")

        if not self.CC_FALLBACK:
            self.logger.error("本番サイトから取得できず、Common Crawl フォールバックも無効です")
            return
        self.logger.warning(
            "本番サイトから取得できません (Akamai による遮断など)。"
            "Common Crawl のアーカイブから取得します。"
        )
        yield from self._crawl_common_crawl(url, seen_ids)

    # ---------------------------------------------------------- #
    #  ブラウザ (画面あり Chromium + 仮想ディスプレイ)             #
    # ---------------------------------------------------------- #
    def _setup(self):
        self._xvfb = None
        self._prev_display = os.environ.get("DISPLAY")
        self._detail_fail_streak = 0
        self._browser_restarts = 0
        self._detail_disabled = False
        if sys.platform.startswith("linux") and not self._prev_display:
            self._start_xvfb()
        self.playwright = sync_playwright().start()
        self._launch_browser()

    def _start_xvfb(self) -> None:
        """空いているディスプレイ番号で Xvfb を起動し、DISPLAY を設定する。"""
        if not shutil.which("Xvfb"):
            self.logger.warning("Xvfb がないため画面ありブラウザを起動できません (ヘッドレスで試します)")
            return
        for num in self.XVFB_DISPLAYS:
            if Path(f"/tmp/.X{num}-lock").exists():
                continue
            proc = subprocess.Popen(
                ["Xvfb", f":{num}", "-screen", "0", "1366x900x24", "-nolisten", "tcp"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            for _ in range(50):
                if proc.poll() is not None or Path(f"/tmp/.X11-unix/X{num}").exists():
                    break
                time.sleep(0.1)
            if proc.poll() is None:
                self._xvfb = proc
                os.environ["DISPLAY"] = f":{num}"
                self.logger.info("仮想ディスプレイ Xvfb を起動しました (DISPLAY=:%d)", num)
                return
        self.logger.warning("Xvfb を起動できませんでした (ヘッドレスで試します)")

    def _launch_browser(self) -> None:
        headless = sys.platform.startswith("linux") and not os.environ.get("DISPLAY")
        self.browser = self.playwright.chromium.launch(
            headless=headless,
            args=["--disable-blink-features=AutomationControlled"],
        )
        self._open_session()

    def _open_session(self) -> None:
        """新しい Cookie の閲覧状態 (コンテキスト) とページを開く。"""
        self.context = self.browser.new_context(
            locale="ja-JP", viewport={"width": 1366, "height": 900}
        )
        self.page = self.context.new_page()
        self._session_fetches = 0

    def _refresh_session(self) -> None:
        """Cookie を作り直す。失敗したらブラウザごと起動し直す。"""
        self.logger.info("Cookie を作り直します (%d 件取得したため)", self._session_fetches)
        try:
            for res in (self.page, self.context):
                if res:
                    res.close()
            self._open_session()
        except Exception as exc:
            self.logger.warning("Cookie を作り直せないため、ブラウザを起動し直します: %s", exc)
            self._restart_browser()

    def _close_browser(self) -> None:
        for res in (self.page, self.context, self.browser):
            try:
                if res:
                    res.close()
            except Exception as exc:  # 落ちたブラウザの後始末は失敗しても続ける
                self.logger.debug("ブラウザの終了に失敗: %s", exc)
        self.page = self.context = self.browser = None

    def _restart_browser(self) -> None:
        self._close_browser()
        self._launch_browser()

    def _teardown_resources(self):
        try:
            # 落ちたブラウザでも例外を出さずに閉じてから、基底で Playwright 本体を止める
            self._close_browser()
            super()._teardown_resources()
        finally:
            if getattr(self, "_xvfb", None) is not None:
                self._xvfb.terminate()
                try:
                    self._xvfb.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self._xvfb.kill()
                self._xvfb = None
                if self._prev_display is None:
                    os.environ.pop("DISPLAY", None)
                else:
                    os.environ["DISPLAY"] = self._prev_display

    def _get_compact(self, url: str, kind: str) -> BeautifulSoup | None:
        """ページを取得し、パースに使う部分だけに縮めた HTML を返す (取得失敗は None)。"""
        script = _JS_COMPACT_LIST if kind == "list" else _JS_COMPACT_DETAIL
        self._not_found = False

        attempts = self.FETCH_ATTEMPTS[kind]

        def _fetch() -> str | None:
            last_error: Exception | None = None
            for attempt in range(attempts):
                if attempt:
                    time.sleep(self.RETRY_WAIT * attempt)
                try:
                    if self._session_fetches >= self.SESSION_REFRESH_EVERY:
                        self._refresh_session()
                    self._session_fetches += 1
                    self.logger.info("取得中 (Playwright): %s", url)
                    res = self.page.goto(url, wait_until="domcontentloaded", timeout=self.NAV_TIMEOUT_MS)
                    status = res.status if res is not None else 0
                    if status in self.NOT_FOUND_STATUSES:
                        self.logger.info("ページがありません (%d): %s", status, url)
                        self._not_found = True
                        return None
                    if status != 200:
                        raise RuntimeError(f"status={status}")
                    if kind == "list":
                        html = self.page.evaluate(script)
                    else:
                        html = self.page.evaluate(script, list(SECTION_LABELS))
                    # 必要な要素が 1 つも無い 200 (ブロック画面など) は取得失敗として扱う。
                    # 一覧は総件数の印があれば正常なページ (求人 0 件の末尾ページなど) とみなす
                    if is_blank_html(html) and not (kind == "list" and 'data-total=""' not in html):
                        raise RuntimeError("ページに求人の内容がありません")
                    return html
                except Exception as exc:
                    last_error = exc
                    self.logger.warning(
                        "取得失敗 (%d/%d) %s: %s", attempt + 1, attempts, url,
                        str(exc).splitlines()[0][:200],
                    )
            raise RuntimeError(f"取得できませんでした: {url}") from last_error

        try:
            html = self._fetch_html_cached(
                url, variant=f"{self.CACHE_VARIANT}:{kind}", fetcher=_fetch
            )
        except Exception as exc:
            self.error_count += 1
            self.logger.warning("%s", exc)
            return None
        return BeautifulSoup(html, "html.parser") if html is not None else None

    # ---------------------------------------------------------- #
    #  [A] 本番サイト                                             #
    # ---------------------------------------------------------- #
    @staticmethod
    def _page_url(url: str, page: int) -> str:
        """一覧の N ページ目の URL (?page=N。他のクエリはそのまま残す)。"""
        parts = urllib.parse.urlsplit(url)
        query = [(k, v) for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True) if k != "page"]
        if page > 1:
            query.append(("page", str(page)))
        return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))

    def _detect_total_pages(self, soup: BeautifulSoup) -> int | None:
        el = soup.select_one("#nh-total")
        total = el.get("data-total", "") if el else ""
        if total.isdigit() and int(total) > 0:
            self.total_items = int(total)
            return -(-int(total) // self.PER_PAGE)
        return None

    def _crawl_live(
        self, url: str, first: BeautifulSoup, seen_ids: set[str]
    ) -> Generator[dict, None, None]:
        total_pages = self._detect_total_pages(first)
        if total_pages:
            self.logger.info(
                "doda 総ページ数: %d / 求人件数: %d 件", total_pages, self.total_items
            )
        else:
            self.logger.warning("総件数を読み取れません。求人が出なくなるまで巡回します")
        max_page = total_pages or 10000

        # 1. 一覧を先に集め切る (数日かかる詳細取得の間に並びがずれるのを避ける)
        cards: list[tuple[dict[str, str], str]] = []
        page = 1
        soup: BeautifulSoup | None = first
        consecutive_empty = 0
        while page <= max_page and consecutive_empty < 5:
            page_url = self._page_url(url, page)
            if page > 1:
                soup = self._get_compact(page_url, "list")
                if soup is None and not self._not_found:
                    # 一時的な不調で一覧を打ち切らないよう、ブラウザを起動し直して 1 回だけ取り直す
                    self.logger.warning(
                        "一覧 %d ページ目を取得できません。%d 秒待ってブラウザを起動し直します",
                        page, self.BROWSER_RESTART_WAIT,
                    )
                    time.sleep(self.BROWSER_RESTART_WAIT)
                    try:
                        self._restart_browser()
                        soup = self._get_compact(page_url, "list")
                    except Exception as exc:
                        # 起動し直せなければ、ここまでに集めた一覧で詳細の取得に進む
                        self.logger.error("ブラウザを起動し直せませんでした。一覧の巡回を終えます: %s", exc)
                        break
            new_cards = 0
            for art in soup.select("article") if soup is not None else []:
                info = self._list_info(art, seen_ids)
                if info is not None:
                    cards.append((info, page_url))
                    new_cards += 1
            # 新しい求人が無い = 取得失敗 / 範囲外
            consecutive_empty = 0 if new_cards else consecutive_empty + 1
            if page % 100 == 0:
                self.logger.info("一覧 %d / %d ページ: 求人 %d 件", page, max_page, len(cards))
            page += 1
        self.logger.info("一覧の巡回を終了しました: %d ページ / 求人 %d 件", page - 1, len(cards))
        if not total_pages:
            self.total_items = len(cards)

        # 2. 各求人の詳細を取得する
        for info, page_url in cards:
            item = self._process_card(info, page_url)
            if item:
                yield item

    def _list_info(self, article, seen_ids: set[str]) -> dict[str, str] | None:
        """一覧の求人カードから求人ID と一覧の表示内容を取り出す (取得済みの求人は None)。"""
        link = article.select_one('a[href*="JobSearchDetail/j_jid"]')
        if not link:
            return None
        m = JID_PATTERN.search(link.get("href", ""))
        if not m:
            return None
        job_id = m.group(1)
        if job_id in seen_ids:
            return None
        seen_ids.add(job_id)

        # 一覧ページのメタデータ（詳細が取れなかったときのフォールバック）
        list_info: dict[str, str] = {"求人ID": job_id}
        name_h2 = article.select_one(".jobCard-header__link h2")
        list_info["_list_name"] = _clean(name_h2.get_text()) if name_h2 else ""
        title_p = article.select_one(".jobCard-header__link p")
        list_info["求人タイトル"] = _clean(title_p.get_text()) if title_p else ""

        # タグから雇用形態を抽出
        tags = [_clean(t.get_text()) for t in article.select(".jobCard-tag")]
        list_info["_employment_list"] = next((t for t in tags if t in EMPLOYMENT_TAGS), "")

        # 一覧の infoList から参考データを拾う（詳細が無い場合のフォールバック）
        for dl in article.select("ul.jobCard-infoList > li dl.jobCard-info"):
            title_el = dl.select_one(".jobCard-info__title")
            content_el = dl.select_one(".jobCard-info__content")
            if not title_el or not content_el:
                continue
            t = _clean(title_el.get_text())
            c = _clean(content_el.get_text())
            if t == "勤務地":
                list_info["_勤務地_list"] = c
            elif t == "給与":
                list_info["_給与_list"] = c
            elif t == "事業":
                list_info["_事業_list"] = c
            elif t == "仕事":
                list_info["_仕事_list"] = c
            elif t == "対象":
                list_info["_対象_list"] = c
        return list_info

    def _process_card(self, list_info: dict[str, str], page_url: str) -> dict | None:
        detail_url = self._detail_url(page_url, list_info["求人ID"])
        soup = None
        if not self._detail_disabled:
            soup = self._get_compact(detail_url, "detail")
            if soup is not None or self._last_fetch_from_cache or self._not_found:
                self._detail_fail_streak = 0
            else:
                self._detail_fail_streak += 1
                if self._detail_fail_streak >= self.DETAIL_FAIL_LIMIT:
                    self._recover_browser()
        if soup is None:
            # 詳細が取れなくても一覧カードの情報 (企業名/勤務地/給与/事業 等) で出力する
            soup = BeautifulSoup("", "html.parser")
            source = "live:list"
        else:
            source = "live"
        return self._parse_detail(soup, detail_url, list_info, source)

    def _recover_browser(self) -> None:
        """詳細の取得失敗が続いたとき: ブラウザを起動し直して待つ。回数を超えたら詳細を諦める。"""
        self._detail_fail_streak = 0
        self._browser_restarts += 1
        if self._browser_restarts > self.BROWSER_RESTART_LIMIT:
            self._detail_disabled = True
            self.logger.error(
                "詳細ページの取得失敗が続くため、以降は一覧の情報だけで出力します "
                "(ブラウザの起動し直し %d 回)", self.BROWSER_RESTART_LIMIT,
            )
            return
        self.logger.warning(
            "詳細ページの取得失敗が %d 回続いたため、%d 秒待ってブラウザを起動し直します (%d/%d)",
            self.DETAIL_FAIL_LIMIT, self.BROWSER_RESTART_WAIT,
            self._browser_restarts, self.BROWSER_RESTART_LIMIT,
        )
        time.sleep(self.BROWSER_RESTART_WAIT)
        try:
            self._restart_browser()
        except Exception as exc:
            self.logger.error("ブラウザを起動し直せませんでした: %s", exc)
            self._detail_disabled = True

    @staticmethod
    def _detail_url(base_url: str, job_id: str) -> str:
        return urllib.parse.urljoin(
            base_url, f"/DodaFront/View/JobSearchDetail/j_jid__{job_id}/-tab__jd/"
        )

    # ---------------------------------------------------------- #
    #  [B] Common Crawl フォールバック                             #
    # ---------------------------------------------------------- #
    def _crawl_common_crawl(
        self, base_url: str, seen_ids: set[str]
    ) -> Generator[dict, None, None]:
        host = urllib.parse.urlsplit(base_url).netloc
        for collection in self._cc_collections():
            for job_id, record in self._cc_job_records(collection, host, seen_ids):
                html = self._cc_fetch_html(record)
                if not html:
                    continue
                item = self._parse_detail(
                    BeautifulSoup(html, "html.parser"),
                    self._detail_url(base_url, job_id),
                    {"求人ID": job_id},
                    f"commoncrawl:{collection}",
                )
                if item:
                    yield item

    def _cc_collections(self) -> list[str]:
        text = self._cc_get_text(self.CC_COLLINFO_URL)
        try:
            data = json.loads(text) if text else []
        except ValueError:
            data = []
        ids = [c["id"] for c in data if isinstance(c, dict) and c.get("id")]
        if not ids:
            self.logger.error("Common Crawl のクロール一覧を取得できませんでした")
        return ids[: self.CC_MAX_COLLECTIONS]

    def _cc_job_records(
        self, collection: str, host: str, seen_ids: set[str]
    ) -> list[tuple[str, dict]]:
        """1 クロール分の求人詳細レコードを job_id ごとに 1 件 (-tab__jd/ 優先) 返す。"""
        params = {
            "url": f"{host}/DodaFront/View/JobSearchDetail/*",
            "output": "json",
            "filter": "status:200",
            "limit": str(self.CC_INDEX_LIMIT),
        }
        index_url = self.CC_INDEX_URL.format(collection=collection)
        text = self._cc_get_text(f"{index_url}?{urllib.parse.urlencode(params)}")

        # 優先度: -tab__jd/ (募集要項) > タブ指定なし > その他タブは使わない
        best: dict[str, tuple[int, dict]] = {}
        for line in (text or "").splitlines():
            if not line.startswith("{"):
                continue
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            path = urllib.parse.urlsplit(rec.get("url", "")).path
            m = JID_PATTERN.search(path)
            if not m or not rec.get("filename"):
                continue
            if "-tab__jd" in path:
                rank = 0
            elif "-tab__" not in path:
                rank = 1
            else:
                continue
            job_id = m.group(1)
            if job_id in seen_ids:
                continue
            if job_id not in best or rank < best[job_id][0]:
                best[job_id] = (rank, rec)

        seen_ids.update(best)
        self.logger.info("%s: 求人詳細 %d 件", collection, len(best))
        return [(jid, rec) for jid, (_, rec) in best.items()]

    def _cc_fetch_html(self, record: dict) -> str:
        """WARC の該当レコードだけを Range 取得して HTML を返す。"""
        try:
            offset = int(record["offset"])
            length = int(record["length"])
        except (KeyError, TypeError, ValueError):
            return ""
        url = self.CC_DATA_URL.format(filename=record["filename"])
        # Accept-Encoding: identity 必須 (gzip 許可だと S3 が SlowDown 503 を返す)
        headers = {
            "Range": f"bytes={offset}-{offset + length - 1}",
            "Accept-Encoding": "identity",
        }
        for attempt in range(3):
            try:
                res = requests.get(url, headers=headers, timeout=self.TIMEOUT)
                if res.status_code in (200, 206) and res.content[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(res.content)
                    break
                self.logger.info(
                    "WARC 取得リトライ (%s): %s", res.status_code, record.get("url")
                )
            except Exception as exc:  # 通信エラー / gzip 破損
                self.logger.info("WARC 取得エラー %s: %s", record.get("url"), exc)
            time.sleep(1.0 + attempt * 2)
        else:
            self.error_count += 1
            return ""

        parts = raw.split(b"\r\n\r\n", 2)
        if len(parts) < 3:
            return ""
        m = re.search(rb"charset=([\w-]+)", parts[1], re.I)
        charset = m.group(1).decode("ascii", "ignore") if m else "utf-8"
        try:
            return parts[2].decode(charset, "replace")
        except LookupError:
            return parts[2].decode("utf-8", "replace")

    def _cc_get_text(self, url: str) -> str:
        # CC インデックスは混雑時に 502/503/504 を返すので数回リトライする
        for attempt in range(3):
            try:
                res = requests.get(url, timeout=(10, 60))
                if res.status_code == 200:
                    return res.text
                if res.status_code == 404:  # 該当クロールに 1 件も無い
                    return ""
                self.logger.info("Common Crawl インデックス応答 %s: %s", res.status_code, url)
            except requests.RequestException as exc:
                self.logger.info("Common Crawl インデックス取得エラー %s: %s", url, exc)
            time.sleep(2.0 + attempt * 3)
        return ""

    # ---------------------------------------------------------- #
    #  求人詳細ページのパース (live / Common Crawl 共通)           #
    # ---------------------------------------------------------- #
    @staticmethod
    def _jsonld_title(soup: BeautifulSoup) -> str:
        for sc in soup.select('script[type="application/ld+json"]'):
            try:
                obj = json.loads(sc.string or "")
            except ValueError:
                continue
            if isinstance(obj, dict) and obj.get("@type") == "JobPosting":
                return _clean(obj.get("title"))
        return ""

    def _parse_detail(
        self, soup: BeautifulSoup, url: str, list_info: dict[str, str], source: str
    ) -> dict | None:
        data: dict = {Schema.URL: url}
        data["求人ID"] = list_info.get("求人ID", "")
        data["求人タイトル"] = list_info.get("求人タイトル", "") or self._jsonld_title(soup)
        data["取得ソース"] = source

        # 企業名: 詳細ページ h1 を優先（NEW/締切間近などの付随表示が混ざらない）
        h1 = soup.select_one(
            "h1.jobSearchDetail-heading__title, h1[class*='jobSearchDetail-heading__title']"
        )
        if h1:
            data[Schema.NAME] = _clean(h1.get_text())
        elif list_info.get("_list_name"):
            data[Schema.NAME] = list_info["_list_name"]

        # 募集要項セクション（div.jobSearchDetail-sectionItem 内の h2/h3 見出しで判定）
        section_labels = {
            "仕事内容", "対象となる方", "勤務地", "勤務時間",
            "雇用形態", "給与", "待遇・福利厚生", "休日・休暇",
        }
        found_sections: dict[str, str] = {}
        for section in soup.select(".jobSearchDetail-sectionItem"):
            title_el = section.select_one("h3, h2")
            if not title_el:
                continue
            title = _clean(title_el.get_text())
            if title not in section_labels:
                continue
            body_text = _clean(section.get_text(" "))
            if body_text.startswith(title):
                body_text = body_text[len(title):].strip()
            found_sections[title] = body_text

        list_fallback = {
            "仕事内容": "_仕事_list", "対象となる方": "_対象_list",
            "勤務地": "_勤務地_list", "給与": "_給与_list",
        }
        for col in (
            "仕事内容", "対象となる方", "勤務地", "勤務時間",
            "給与", "待遇・福利厚生", "休日・休暇",
        ):
            data[col] = found_sections.get(col, "") or list_info.get(list_fallback.get(col, ""), "")

        # 雇用形態: 詳細セクション → 一覧タグの順でフォールバック
        data["雇用形態"] = (
            found_sections.get("雇用形態", "")
            or list_info.get("_employment_list", "")
        )

        # 会社概要 DL（DescriptionList-module_...）
        company_info: dict[str, str] = {}
        for dl in soup.select('dl[class*="DescriptionList"]'):
            dts = dl.find_all("dt")
            dds = dl.find_all("dd")
            for i, dt in enumerate(dts):
                if i >= len(dds):
                    break
                key = _clean(dt.get_text())
                val = _clean(dds[i].get_text(" "))
                if key:
                    company_info[key] = val

        # 事業内容 (LOB): 規約の条件で事業概要は取得禁止のため常に空にする
        # (一覧カードの「事業」欄も同じ内容なので使わない)
        data[Schema.LOB] = ""

        # 所在地 → 郵便番号 / 都道府県 / 住所
        address = company_info.get("所在地", "")
        post_code = ""
        pref = ""
        rest = ""
        if address:
            pm = POSTAL_PATTERN.search(address)
            if pm:
                post_code = pm.group(1)
                address = POSTAL_PATTERN.sub("", address, count=1).strip()
            prm = PREF_PATTERN.match(address)
            if prm:
                pref = prm.group(1)
                rest = address[prm.end():].strip()
            else:
                rest = address
        data[Schema.POST_CODE] = post_code
        data[Schema.PREF] = pref
        data[Schema.ADDR] = rest

        # 代表者 → 役職 + 氏名 に分離
        rep = company_info.get("代表者", "")
        pos_nm = ""
        rep_nm = ""
        if rep:
            rm = REP_PATTERN.match(rep)
            if rm:
                pos_nm = rm.group(1)
                rep_nm = _clean(rm.group(2))
            else:
                rep_nm = rep
        data[Schema.POS_NM] = pos_nm
        data[Schema.REP_NM] = rep_nm

        # 従業員数・資本金・売上高・平均年齢は規約の条件で範囲にして出す
        data[Schema.EMP_NUM] = _to_range(_parse_employees(company_info.get("従業員数", "")), EMP_RANGES)
        data[Schema.CAP] = _to_range(_parse_yen(company_info.get("資本金", "")), CAP_RANGES)
        data[Schema.OPEN_DATE] = company_info.get("設立", "")
        data[Schema.HP] = company_info.get("企業URL", "")

        # EXTRA: 売上高 / 平均年齢 (範囲。無い・読み取れなければ空)
        data["売上高"] = _to_range(_parse_yen(company_info.get("売上高", "")), SALES_RANGES)
        data["平均年齢"] = _to_range(_parse_age(company_info.get("平均年齢", "")), AGE_RANGES)

        # サイト定義業種（doda は求人カテゴリが検索 URL 側に持たれるため空）
        data[Schema.CAT_SITE] = ""

        if not data.get(Schema.NAME):
            return None
        return data


if __name__ == "__main__":
    import logging

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    scraper = DodaScraper()
    scraper.execute("https://doda.jp/DodaFront/View/JobSearchList.action")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
