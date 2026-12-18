# scripts/sites/jobs/pet_recruit.py
"""
ペットリクルート (pet-recruit.com) — 動物病院・ペット業界の求人情報スクレイパー

取得対象:
    - 全国 47 都道府県の求人 (求人単位・求人ID で重複除外)
    - 企業名, HP(sameAs), 代表者名, 設立, 従業員数, 職種, 雇用形態, 給与,
      福利厚生, 勤務時間, 休日・休暇, 勤務地(郵便番号/住所), アクセス, 求人詳細URL

取得フロー:
    {url}&area[]={1..47}  (301 で /tokyo/ 等の静的 SEO URL にリダイレクト)
      → ページ内 JS の STATIC_BASE ("/tokyo/") を読み取り
      → {STATIC_BASE}?page=N (N は 0 始まり。素の URL = 1 ページ目, 100 件/ページ)
        → 求人詳細 detail.html&id={id} の JSON-LD (JobPosting) を取得して即 yield

備考:
    - JSON-LD の description は「<p>ラベル<br>値</p>」形式の HTML で、
      代表者名・設立・従業員数・アクセス・本社・応募電話番号はここからのみ取得できる。
    - 仕事内容・業務内容・PR 文などの長文プロースは著作権リスクのため取得しない。
    - 存在しない求人 ID は ./404.html へリダイレクトされ JSON-LD が無い → スキップ。
    - 利用規約 (kiyaku.html) にスクレイピング/クローリングの明示的な禁止条項は無い。

実行方法:
    # ローカルテスト
    python scripts/sites/jobs/pet_recruit.py

    # Prefect Flow 経由
    python bin/run_flow.py --site-id pet_recruit
"""

import json
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

_project_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

import bs4

from src.framework.static import StaticCrawler
from src.const.schema import Schema

_PREF_CODES = range(1, 48)
_DETAIL_RE = re.compile(r"detail\.html&id=(\d+)")
_STATIC_BASE_RE = re.compile(r'STATIC_BASE\s*=\s*"([^"]*)"')
_TOTAL_RE = re.compile(r"全([\d,]+)件")
_TEL_RE = re.compile(r"0\d{1,4}-\d{1,4}-\d{3,4}|0120-?\d{2,3}-?\d{3,4}|0\d{9,10}")
_MAX_PAGES = 200  # 1 都道府県あたりの安全上限 (無限ループ防止)


class PetRecruit(StaticCrawler):
    """ペットリクルート スクレイパー"""

    DELAY = 2.0  # 低負荷指定
    EXTRA_COLUMNS = [
        "求人ID",
        "職種",
        "雇用形態",
        "給与",
        "福利厚生",
        "勤務時間",
        "休日・休暇",
        "アクセス",
        "本社所在地",
        "掲載日",
        "掲載期限",
        "求人詳細URL",
    ]

    # ------------------------------------------------------------------
    # 一覧
    # ------------------------------------------------------------------
    def parse(self, url: str):
        seen: set[str] = set()
        base = url.split("&", 1)[0]  # 念のため既存の検索条件を除去 (= url のルート)
        total = 0

        for code in _PREF_CODES:
            pref_url = f"{base}&area[]={code}"
            soup, html = self._get_soup_and_html(pref_url)
            if soup is None:
                continue

            m = _STATIC_BASE_RE.search(html)
            static_base = urljoin(url, m.group(1)) if m and m.group(1) else None
            m_total = _TOTAL_RE.search(soup.get_text(" ", strip=True))
            if m_total:
                total += int(m_total.group(1).replace(",", ""))
                self.total_items = total

            for page in range(_MAX_PAGES):
                if page > 0:
                    if not static_base:
                        break
                    soup, html = self._get_soup_and_html(f"{static_base}?page={page}")
                    if soup is None:
                        break

                ids = self._extract_ids(soup)
                new_ids = [i for i in ids if i not in seen]
                if not ids or not new_ids:
                    break

                for job_id in new_ids:
                    seen.add(job_id)
                    item = self._parse_detail(urljoin(url, f"/detail.html&id={job_id}"), job_id)
                    if item:
                        yield item

    def _get_soup_and_html(self, url: str):
        soup = self.get_soup(url)
        if soup is None:
            return None, ""
        return soup, str(soup)

    @staticmethod
    def _extract_ids(soup: bs4.BeautifulSoup) -> list[str]:
        ids: list[str] = []
        # 求人カード見出し (recruit_list_head_main) 内のリンクのみ対象 (おすすめ枠等の混入防止)
        anchors = soup.select(".recruit_list_head_main a[href*='detail.html&id=']")
        if not anchors:
            anchors = soup.select("a[href*='detail.html&id=']")
        for a in anchors:
            m = _DETAIL_RE.search(a.get("href", ""))
            if m and m.group(1) not in ids:
                ids.append(m.group(1))
        return ids

    # ------------------------------------------------------------------
    # 詳細
    # ------------------------------------------------------------------
    def _parse_detail(self, detail_url: str, job_id: str) -> dict | None:
        soup = self.get_soup(detail_url)
        if soup is None:
            return None

        job = None
        for sc in soup.select('script[type="application/ld+json"]'):
            try:
                data = json.loads(sc.string or "", strict=False)
            except (json.JSONDecodeError, TypeError):
                continue
            if isinstance(data, dict) and data.get("@type") == "JobPosting":
                job = data
                break
        if not job:
            self.logger.warning("JobPosting JSON-LD 無し (掲載終了?): %s", detail_url)
            return None

        fields = self._parse_description(job.get("description", ""))
        org = job.get("hiringOrganization") or {}
        addr = ((job.get("jobLocation") or {}).get("address")) or {}

        name = _clean(org.get("name")) or fields.get("法人名", "") or fields.get("会社名", "")
        locality = _clean(addr.get("addressLocality"))
        street = _clean(addr.get("streetAddress"))
        if locality and not street.startswith(locality):
            address = locality + street
        else:
            address = street

        salary = fields.get("給与", "")
        salary = salary.split("\n", 1)[0].strip() if salary else ""

        benefits = _clean(job.get("jobBenefits")) or fields.get("待遇及び福利厚生", "")
        work_hours = _clean(job.get("workHours")) or fields.get("勤務時間", "")

        return {
            Schema.NAME: name,
            Schema.PREF: _clean(addr.get("addressRegion")),
            Schema.POST_CODE: _clean(addr.get("postalCode")),
            Schema.ADDR: address,
            Schema.TEL: self._pick_tel(fields.get("応募方法", "")),
            Schema.REP_NM: fields.get("代表者名", ""),
            Schema.OPEN_DATE: fields.get("設立", ""),
            Schema.EMP_NUM: fields.get("従業員数", ""),
            Schema.HP: _clean(org.get("sameAs")) or fields.get("ホームページ", ""),
            Schema.CAT_SITE: _clean(job.get("title")) or fields.get("募集職種", ""),
            Schema.URL: detail_url,
            "求人ID": job_id,
            "職種": _clean(job.get("title")) or fields.get("募集職種", ""),
            "雇用形態": fields.get("雇用形態", "") or _clean(job.get("employmentType")),
            "給与": salary,
            "福利厚生": benefits,
            "勤務時間": work_hours,
            "休日・休暇": fields.get("休日･休暇", "") or fields.get("休日・休暇", ""),
            "アクセス": fields.get("アクセス", ""),
            "本社所在地": fields.get("本社", ""),
            "掲載日": _clean(job.get("datePosted")),
            "掲載期限": _clean(job.get("validThrough"))[:10],
            "求人詳細URL": _clean(job.get("url")) or detail_url,
        }

    @staticmethod
    def _parse_description(desc_html: str) -> dict[str, str]:
        """description の「<p>ラベル<br>値</p>」を {ラベル: 値} に変換する。"""
        fields: dict[str, str] = {}
        if not desc_html:
            return fields
        dsoup = bs4.BeautifulSoup(desc_html, "html.parser")
        for p in dsoup.find_all("p"):
            for br in p.find_all("br"):
                br.replace_with("\n")
            text = p.get_text()
            if "\n" not in text:
                continue
            label, value = text.split("\n", 1)
            label = label.strip()
            if not label or len(label) > 15 or label in fields:
                continue
            lines = [ln.strip() for ln in value.replace("\r", "").split("\n")]
            fields[label] = "\n".join(ln for ln in lines if ln)
        return fields

    @staticmethod
    def _pick_tel(text: str) -> str:
        m = _TEL_RE.search(text or "")
        return m.group(0) if m else ""


def _clean(v) -> str:
    if v is None:
        return ""
    if isinstance(v, list):
        v = v[0] if v else ""
    return re.sub(r"[ \t]+", " ", str(v).replace("\r", "")).strip()


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    scraper = PetRecruit()
    # 🔒 この URL は sites.yml に登録する url と完全一致させること (SSOT = sites.yml)。
    scraper.execute("https://pet-recruit.com/s/")

    print(f"\n出力ファイル: {scraper.output_filepath}")
    print(f"取得件数: {scraper.item_count}")
