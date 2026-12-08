"""
ジョブスル（建築建設） — 建築・建設業界の地域別求人サイト (job-sul.com)

取得対象:
    - 建築建設カテゴリ (/{地域}/building) の全地域版の全求人。地域版は東海 / 関西 / 関東
      (トップページのリンク + sitemap.xml から /{地域}/building を自動検出。
       検出できない場合は既定 3 地域)。各行に「地域版」列を付与
    - トップページに地域選択 UI は無く /kansai/building へリダイレクトされるため、
      全地域の列挙は実質 sitemap.xml が主ソース (2026-12 時点で 3 地域)

取得フロー:
    1. 一覧ページ /{地域}/building を取得。「もっと見る」はクライアント側の表示切替で、
       全求人の JSON (id, title, company_name, salary, location, job_type ...) が
       Next.js RSC ペイロード (self.__next_f.push) に初期埋め込みされている
    2. 求人ごとに詳細 /{地域}/building/jobs/{id} を取得し、JSON-LD JobPosting
       (勤務地の市区町村) / 見出しカード (職種・給与・勤務地・勤務時間・経験資格) /
       企業情報 dl (会社名・所在地・HP) を抽出して即 yield

注意:
    - robots.txt の Disallow (/areas/ /companies/ /api/ /job-types/ 等) にはアクセスしない
    - TEL・採用担当者名は詳細ページに掲載が無い (応募はフォームのみ) ため取得不可
    - 仕事内容・PR 文は長文の自由記述のため取得しない (著作権リスク)

実行方法:
    python scripts/sites/jobs/job_sul.py
    docker compose exec worker python /app/bin/run_flow.py --site-id job_sul
"""

import json
import re
import sys
import warnings
from pathlib import Path
from urllib.parse import urljoin, urlparse

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

from src.framework.static import StaticCrawler
from src.const.schema import Schema
from bs4 import XMLParsedAsHTMLWarning

warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)

_DEFAULT_REGIONS = ["tokai", "kansai", "kanto"]
_REGION_NAMES = {
    "tokai": "東海", "kansai": "関西", "kanto": "関東",
    "hokkaido": "北海道", "tohoku": "東北", "hokuriku": "北陸", "koshinetsu": "甲信越",
    "chugoku": "中国", "shikoku": "四国", "kyushu": "九州", "okinawa": "沖縄",
}
_PREFS = (
    "北海道|青森県|岩手県|宮城県|秋田県|山形県|福島県|茨城県|栃木県|群馬県|埼玉県|千葉県|東京都|"
    "神奈川県|新潟県|富山県|石川県|福井県|山梨県|長野県|岐阜県|静岡県|愛知県|三重県|滋賀県|京都府|"
    "大阪府|兵庫県|奈良県|和歌山県|鳥取県|島根県|岡山県|広島県|山口県|徳島県|香川県|愛媛県|高知県|"
    "福岡県|佐賀県|長崎県|熊本県|大分県|宮崎県|鹿児島県|沖縄県"
)
_PREF_RE = re.compile(rf"^({_PREFS})")
_RSC_RE = re.compile(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)', re.S)
_JOB_START_RE = re.compile(r'\{"id":"[0-9a-f-]{36}","title":')
_ZIP_RE = re.compile(r"〒?\s*(\d{3})[-－ー‐](\d{4})")

_COL_TITLE = "求人タイトル"
_COL_JOBTYPE = "職種"
_COL_EMP = "雇用形態"
_COL_CITY = "勤務地(市区町村)"
_COL_WORKLOC = "勤務地住所"
_COL_SALARY = "給与"
_COL_HOURS = "勤務時間"
_COL_QUAL = "経験・資格"
_COL_POSTED = "掲載日"
_COL_VALID = "掲載期限"
_COL_REGION = "地域版"


def _clean(text: str) -> str:
    text = re.sub(r"\s*\n\s*", " / ", (text or "").strip())
    return re.sub(r"[ \t\u3000]+", " ", text).strip()


class JobSulCrawler(StaticCrawler):
    """ジョブスル（建築建設） スクレイパー"""

    DELAY = 2.0  # 低頻度巡回 (備考指示)
    CONTINUE_ON_ERROR = True
    EXTRA_COLUMNS = [
        _COL_TITLE, _COL_JOBTYPE, _COL_EMP, _COL_CITY, _COL_WORKLOC, _COL_SALARY,
        _COL_HOURS, _COL_QUAL, _COL_POSTED, _COL_VALID, _COL_REGION,
    ]

    # ------------------------------------------------------------------ 一覧
    def _region_roots(self, url: str) -> list[str]:
        """url と同じカテゴリ (building) の全地域版ルート URL。url 自身を先頭にする。"""
        parsed = urlparse(url)
        parts = [p for p in parsed.path.split("/") if p]
        region, category = (parts + ["", ""])[:2] if len(parts) >= 2 else ("", "building")
        regions = []
        # 1) トップページ (地域選択) のリンク。トップは既定地域の一覧へリダイレクトされる
        top = self.get_soup(urljoin(url, "/"))
        if top is not None:
            link_pat = re.compile(rf"^(?:https?://[^/]+)?/([a-z0-9-]+)/{re.escape(category)}/?$")
            for a in top.find_all("a", href=True):
                m = link_pat.match(a["href"].strip())
                if m and m.group(1) not in regions:
                    regions.append(m.group(1))
        # 2) sitemap.xml の /{地域}/{category} (全地域版が列挙されている)
        soup = self.get_soup(urljoin(url, "/sitemap.xml"))
        if soup is not None:
            pat = re.compile(rf"^https?://[^/]+/([a-z0-9-]+)/{re.escape(category)}/?$")
            for loc in soup.find_all("loc"):
                m = pat.match(loc.get_text(strip=True))
                if m and m.group(1) not in regions:
                    regions.append(m.group(1))
        self.logger.info("検出した地域版: %s", regions)
        if not regions:
            regions = list(_DEFAULT_REGIONS)
        if region:
            regions = [region] + [r for r in regions if r != region]
        return [(r, urljoin(url, f"/{r}/{category}")) for r in regions]

    @staticmethod
    def _jobs_from_list(soup) -> list[dict]:
        payload = []
        for sc in soup.find_all("script"):
            for chunk in _RSC_RE.findall(sc.string or ""):
                try:
                    payload.append(json.loads(f'"{chunk}"'))
                except json.JSONDecodeError:
                    continue
        s = "".join(payload)
        dec = json.JSONDecoder()
        jobs, seen = [], set()
        for m in _JOB_START_RE.finditer(s):
            try:
                obj, _ = dec.raw_decode(s, m.start())
            except json.JSONDecodeError:
                continue
            if "slug" not in obj or obj["id"] in seen:
                continue
            seen.add(obj["id"])
            jobs.append(obj)
        return jobs

    # ------------------------------------------------------------------ 詳細
    @staticmethod
    def _card_values(soup) -> dict:
        """見出しカード (span ラベル → 親の次兄弟が値)。関連求人セクションは除外。"""
        vals = {}
        labels = {"職種", "給与", "勤務地", "勤務時間", "雇用形態", "経験・資格"}
        for sp in soup.find_all("span"):
            label = sp.get_text(strip=True)
            if label not in labels or label in vals or sp.find(True):
                continue
            sec = sp.find_parent("section")
            if sec is not None and sec.find("h2") and "関連求人" in sec.find("h2").get_text():
                continue
            nxt = sp.parent.find_next_sibling() if sp.parent else None
            if nxt is not None:
                vals[label] = _clean(nxt.get_text("\n", strip=True))
        return vals

    @staticmethod
    def _company_info(soup) -> dict:
        info = {}
        for dl in soup.find_all("dl"):
            for dt in dl.find_all("dt"):
                dd = dt.find_next_sibling("dd")
                if dd is not None:
                    info.setdefault(dt.get_text(strip=True), _clean(dd.get_text(" ", strip=True)))
            if "会社名" in info:
                break
        return info

    @staticmethod
    def _jobposting(soup) -> dict:
        for sc in soup.find_all("script", type="application/ld+json"):
            try:
                data = json.loads(sc.string or "")
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict) and data.get("@type") == "JobPosting":
                return data
        return {}

    # ------------------------------------------------------------------ main
    def parse(self, url: str):
        seen_ids = set()
        self.total_items = 0
        for region, root in self._region_roots(url):
            list_soup = self.get_soup(root)
            if list_soup is None:
                continue
            jobs = self._jobs_from_list(list_soup)
            self.logger.info("%s: %d 件", root, len(jobs))
            self.total_items += len(jobs)
            for job in jobs:
                if job["id"] in seen_ids:
                    continue
                seen_ids.add(job["id"])
                detail_url = urljoin(root + "/", f"jobs/{job['id']}")
                yield self._build_item(job, detail_url, region)

    def _build_item(self, job: dict, detail_url: str, region: str) -> dict:
        soup = self.get_soup(detail_url)
        card, info, jp = {}, {}, {}
        if soup is not None:
            card = self._card_values(soup)
            info = self._company_info(soup)
            jp = self._jobposting(soup)
        addr_ld = ((jp.get("jobLocation") or {}).get("address") or {}) if isinstance(jp.get("jobLocation"), dict) else {}

        name = info.get("会社名") or (job.get("company_name") or "").strip()
        comp_addr = info.get("所在地", "")
        post_code = ""
        m = _ZIP_RE.search(comp_addr)
        if m:
            post_code = f"{m.group(1)}-{m.group(2)}"
            comp_addr = _ZIP_RE.sub("", comp_addr, count=1).strip()
        pref = ""
        pm = _PREF_RE.match(comp_addr)
        if pm:
            pref = pm.group(1)
            comp_addr = comp_addr[pm.end():].strip()
        else:
            pref = addr_ld.get("addressRegion", "") or ""
            if not pref:
                lm = _PREF_RE.match(job.get("location") or "")
                pref = lm.group(1) if lm else ""

        job_types = job.get("job_type") or []
        if isinstance(job_types, str):
            job_types = [job_types]

        return {
            Schema.NAME: name,
            Schema.PREF: pref,
            Schema.POST_CODE: post_code,
            Schema.ADDR: comp_addr,
            Schema.TEL: "",
            Schema.HP: info.get("HP", ""),
            Schema.CAT_SITE: "/".join(job_types),
            Schema.URL: detail_url,
            _COL_TITLE: (job.get("title") or "").strip(),
            _COL_JOBTYPE: card.get("職種") or "/".join(job_types),
            _COL_EMP: card.get("雇用形態") or job.get("employment_type") or "",
            _COL_CITY: addr_ld.get("addressLocality") or card.get("勤務地", ""),
            _COL_WORKLOC: _clean(job.get("location") or ""),
            _COL_SALARY: card.get("給与") or _clean(job.get("salary") or ""),
            _COL_HOURS: card.get("勤務時間") or _clean(job.get("work_hours") or ""),
            _COL_QUAL: card.get("経験・資格", ""),
            _COL_POSTED: jp.get("datePosted", ""),
            _COL_VALID: jp.get("validThrough", ""),
            _COL_REGION: _REGION_NAMES.get(region, region),
        }


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = JobSulCrawler()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://job-sul.com/tokai/building")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
