"""
===============================================================================
Вход:  Links.xlsx (колонка "Ссылка" по умолчанию)
Выход: result.xlsx
  - sheet "result": берём только записи, где ровно 1 судно
  - sheet "skipped": ссылки, которые пропущены (0 судов или >1 или ошибка)

Режимы скачивания:
- requests  : быстрый, но может ловить 403/капчу
- playwright: медленнее, но чаще проходит блокировки
- auto      : сначала requests, при блокировке/ошибке — playwright

Зависимости:
  pip install -U requests beautifulsoup4 lxml pandas openpyxl
  pip install -U playwright
  playwright install chromium

Запуск:
  python vesselfinder_to_excel.py --input Links.xlsx --output result.xlsx
  python vesselfinder_to_excel.py --mode playwright
===============================================================================
"""

from __future__ import annotations

import argparse
import random
import re
import time
from dataclasses import dataclass
from typing import Optional, List, Tuple
from urllib.parse import urlsplit, urlunsplit, parse_qs, urlencode

import pandas as pd
import requests
from bs4 import BeautifulSoup


BASE = "https://www.vesselfinder.com"


@dataclass
class VesselInfo:
    name: str
    imo: Optional[str]
    mmsi: Optional[str]
    vtype: Optional[str]
    details_url: str
    source_url: str
    fetch_mode: str


def normalize_url(url: str) -> str:
    """Аккуратно приводит URL в валидный вид (в т.ч. кодирует пробелы в query)."""
    url = (url or "").strip()
    if not url:
        return url

    parts = urlsplit(url)
    if parts.query:
        qs = parse_qs(parts.query, keep_blank_values=True)
        new_query = urlencode(qs, doseq=True)  # кодирует пробелы как '+'
        url = urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))

    url = requests.utils.requote_uri(url)
    return url


def session_factory() -> requests.Session:
    s = requests.Session()
    s.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0 Safari/537.36"
            ),
            "Accept-Language": "ru,en;q=0.8",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Connection": "keep-alive",
        }
    )
    return s


def get_with_retry(
    s: requests.Session,
    url: str,
    *,
    timeout: int = 30,
    max_retries: int = 3,
) -> requests.Response:
    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            r = s.get(url, timeout=timeout, allow_redirects=True)
            # иногда может быть 403/429 — попробуем ещё раз с бэкоффом
            if r.status_code in (403, 429, 500, 502, 503, 504):
                sleep = min(20, (2 ** attempt) + random.random())
                time.sleep(sleep)
                continue
            r.raise_for_status()
            return r
        except Exception as e:
            last_exc = e
            sleep = min(20, (2 ** attempt) + random.random())
            time.sleep(sleep)
    raise RuntimeError(f"Не удалось скачать {url}. Последняя ошибка: {last_exc}")


def abs_url(href: str) -> str:
    if not href:
        return ""
    href = href.strip()
    if href.startswith("http://") or href.startswith("https://"):
        return href
    if href.startswith("//"):
        return "https:" + href
    if href.startswith("/"):
        return BASE + href
    return BASE + "/" + href


def looks_like_block(html: str) -> bool:
    """Грубая эвристика на капчу/блок."""
    if not html:
        return True
    h = html.lower()
    patterns = [
        "captcha",
        "cloudflare",
        "access denied",
        "verify you are",
        "unusual traffic",
        "/cdn-cgi/",
        "please enable cookies",
        "blocked",
        "temporarily unavailable",
    ]
    return any(p in h for p in patterns)


class RequestsFetcher:
    def __init__(self, timeout: int = 30, max_retries: int = 3):
        self.s = session_factory()
        self.timeout = timeout
        self.max_retries = max_retries

    def fetch(self, url: str) -> Tuple[str, str]:
        r = get_with_retry(self.s, url, timeout=self.timeout, max_retries=self.max_retries)
        return r.url, r.text


class PlaywrightFetcher:
    def __init__(self, *, headless: bool = True, timeout: int = 45):
        try:
            from playwright.sync_api import sync_playwright  # type: ignore
        except ImportError as e:
            raise RuntimeError(
                "Playwright не установлен. Установите:\n"
                "  pip install -U playwright\n"
                "  playwright install chromium"
            ) from e

        self._sync_playwright = sync_playwright
        self.headless = headless
        self.timeout = timeout
        self._pw = None
        self._browser = None
        self._context = None
        self._page = None

    def start(self) -> None:
        self._pw = self._sync_playwright().start()
        self._browser = self._pw.chromium.launch(headless=self.headless)
        self._context = self._browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0 Safari/537.36"
            ),
            locale="ru-RU",
            extra_http_headers={
                "Accept-Language": "ru,en;q=0.8",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            },
        )
        self._page = self._context.new_page()

    def close(self) -> None:
        try:
            if self._context:
                self._context.close()
        finally:
            try:
                if self._browser:
                    self._browser.close()
            finally:
                if self._pw:
                    self._pw.stop()

        self._pw = self._browser = self._context = self._page = None

    def fetch(self, url: str) -> Tuple[str, str]:
        if not self._page:
            raise RuntimeError("PlaywrightFetcher не запущен. Вызовите start().")

        self._page.goto(url, wait_until="domcontentloaded", timeout=self.timeout * 1000)
        self._page.wait_for_timeout(250)
        final_url = self._page.url
        html = self._page.content()
        return final_url, html


def extract_result_vessel_links_from_search_html(html: str) -> List[str]:
    """Извлекает ссылки на страницы судов из HTML страницы поиска."""
    soup = BeautifulSoup(html, "lxml")
    candidates = set()

    table = soup.select_one("table.results, table[class*='results'], table#results")
    if table:
        for a in table.select("a[href*='/vessels/details/']"):
            href = a.get("href")
            if href and "/vessels/details/" in href:
                candidates.add(href.split("?")[0].split("#")[0])

    if not candidates:
        for sel in ("div#content", "div.content", "div.results", "div.search_results", "div#results"):
            cont = soup.select_one(sel)
            if not cont:
                continue
            for a in cont.select("a[href*='/vessels/details/']"):
                href = a.get("href")
                if href and "/vessels/details/" in href:
                    candidates.add(href.split("?")[0].split("#")[0])
            if candidates:
                break

    if not candidates:
        for a in soup.find_all("a", href=True):
            href = a["href"]
            if "/vessels/details/" in href and href.startswith("/"):
                candidates.add(href.split("?")[0].split("#")[0])

    out = sorted(set(abs_url(h) for h in candidates))
    return out


def parse_vessel_details(html: str) -> Tuple[str, Optional[str], Optional[str], Optional[str]]:
    """Парсит страницу судна /vessels/details/... -> (name, imo, mmsi, vtype)."""
    soup = BeautifulSoup(html, "lxml")

    name = ""
    h1 = soup.find("h1")
    if h1:
        name = h1.get_text(" ", strip=True)

    kv = {}
    for table in soup.find_all("table"):
        for tr in table.find_all("tr"):
            cells = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
            if len(cells) >= 2:
                k, v = cells[0], cells[1]
                if k and v and len(k) <= 60:
                    kv[k] = v

    def kv_get(possible_keys: List[str]) -> Optional[str]:
        for pk in possible_keys:
            for k, v in kv.items():
                if k.strip().lower() == pk.lower():
                    return v
        for pk in possible_keys:
            pkl = pk.lower()
            for k, v in kv.items():
                if pkl in k.strip().lower():
                    return v
        return None

    name2 = kv_get(["Vessel Name", "Имя судна", "Название судна", "Ship Name"])
    if name2 and (not name or len(name2) > len(name)):
        name = name2

    imo = kv_get(["IMO number", "IMO номер", "IMO", "Номер IMO"])
    mmsi = kv_get(["MMSI", "MMSI number", "MMSI номер"])
    vtype = kv_get(["Ship Type", "Тип", "Тип судна", "AIS Type", "AIS тип"])

    text = soup.get_text("\n", strip=True)

    if not imo:
        m = re.search(r"\bIMO(?:\s*(?:number|номер))?\s*[:№]?\s*(\d{7})\b", text, flags=re.I)
        if m:
            imo = m.group(1)

    if not mmsi:
        m = re.search(r"\bMMSI(?:\s*(?:number|номер))?\s*[:№]?\s*(\d{9})\b", text, flags=re.I)
        if m:
            mmsi = m.group(1)

    if not vtype:
        m = re.search(
            r"\bis a[n]?\s+([A-Za-z][A-Za-z \-/]+?)\s+(?:built|and currently)\b",
            text,
            flags=re.I,
        )
        if m:
            vtype = m.group(1).strip()

    name = (name or "").strip()
    if imo:
        imo = re.sub(r"\D", "", imo)[:7] or None
    if mmsi:
        mmsi = re.sub(r"\D", "", mmsi)[:9] or None
    if vtype:
        vtype = vtype.strip()

    return name, imo, mmsi, vtype


def process_one_link_fetch(
    fetch_final_and_html,
    source_url: str,
    fetch_mode_label: str,
) -> Tuple[Optional[VesselInfo], Optional[str]]:
    """
    Возвращает (VesselInfo|None, reason_if_skipped|None)
    fetch_final_and_html(url) -> (final_url, html)
    """
    source_url_n = normalize_url(source_url)
    if not source_url_n:
        return None, "пустая ссылка"

    final_url, html = fetch_final_and_html(source_url_n)

    if looks_like_block(html):
        return None, "похоже на блок/капчу"

    if "/vessels/details/" in final_url:
        details_url = final_url
        name, imo, mmsi, vtype = parse_vessel_details(html)
        if not name:
            return None, "не удалось распарсить details (возможно блок/капча)"
        return (
            VesselInfo(
                name=name,
                imo=imo,
                mmsi=mmsi,
                vtype=vtype,
                details_url=details_url,
                source_url=source_url,
                fetch_mode=fetch_mode_label,
            ),
            None,
        )

    detail_links = extract_result_vessel_links_from_search_html(html)

    if len(detail_links) == 0:
        return None, "0 судов (нет результатов)"
    if len(detail_links) > 1:
        return None, f">1 судна ({len(detail_links)} результатов)"

    details_url = detail_links[0]
    final2, html2 = fetch_final_and_html(details_url)
    if looks_like_block(html2):
        return None, "похоже на блок/капчу (details)"

    name, imo, mmsi, vtype = parse_vessel_details(html2)
    if not name:
        return None, "не удалось распарсить details (возможно блок/капча)"

    return (
        VesselInfo(
            name=name,
            imo=imo,
            mmsi=mmsi,
            vtype=vtype,
            details_url=final2 or details_url,
            source_url=source_url,
            fetch_mode=fetch_mode_label,
        ),
        None,
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="Links.xlsx", help="Входной Excel файл")
    ap.add_argument("--output", default="result.xlsx", help="Выходной Excel файл")
    ap.add_argument("--column", default="Ссылка", help="Название колонки со ссылками")
    ap.add_argument("--sleep-min", type=float, default=0.4, help="Минимальная пауза между запросами (сек)")
    ap.add_argument("--sleep-max", type=float, default=1.0, help="Максимальная пауза между запросами (сек)")
    ap.add_argument("--limit", type=int, default=0, help="Ограничить кол-во ссылок (0 = без лимита)")
    ap.add_argument(
        "--mode",
        choices=["requests", "playwright", "auto"],
        default="auto",
        help="Режим скачивания: requests / playwright / auto",
    )
    ap.add_argument("--pw-headless", action="store_true", help="Playwright: headless режим (по умолчанию true)")
    ap.add_argument("--pw-headed", action="store_true", help="Playwright: показывать окно браузера (headed)")
    ap.add_argument("--pw-timeout", type=int, default=45, help="Playwright: timeout на переход (сек)")
    args = ap.parse_args()

    df = pd.read_excel(args.input)
    if args.column not in df.columns:
        raise SystemExit(f"Колонка '{args.column}' не найдена. Есть колонки: {list(df.columns)}")

    links = df[args.column].dropna().astype(str).tolist()
    if args.limit and args.limit > 0:
        links = links[: args.limit]

    req = RequestsFetcher(timeout=30, max_retries=3)

    pw = None
    if args.mode in ("playwright", "auto"):
        headless = True
        if args.pw_headed:
            headless = False
        if args.pw_headless:
            headless = True
        pw = PlaywrightFetcher(headless=headless, timeout=args.pw_timeout)
        pw.start()

    def fetch_requests(u: str) -> Tuple[str, str]:
        return req.fetch(u)

    def fetch_playwright(u: str) -> Tuple[str, str]:
        if not pw:
            raise RuntimeError("Playwright fetcher не инициализирован")
        return pw.fetch(u)

    def fetch_auto(u: str) -> Tuple[str, str, str]:
        try:
            final_url, html = fetch_requests(u)
            if looks_like_block(html):
                raise RuntimeError("blocked")
            return final_url, html, "requests"
        except Exception:
            final_url, html = fetch_playwright(u)
            return final_url, html, "playwright"

    result_rows = []
    skipped_rows = []

    total = len(links)
    try:
        for i, url in enumerate(links, start=1):
            try:
                if args.mode == "requests":
                    info, reason = process_one_link_fetch(fetch_requests, url, "requests")
                elif args.mode == "playwright":
                    info, reason = process_one_link_fetch(fetch_playwright, url, "playwright")
                else:
                    # auto
                    def _auto_fetch(u: str) -> Tuple[str, str]:
                        fu, html, used = fetch_auto(u)
                        _auto_fetch.used = used  # type: ignore
                        return fu, html

                    _auto_fetch.used = "requests"  # type: ignore
                    info, reason = process_one_link_fetch(_auto_fetch, url, "auto:" + _auto_fetch.used)

                if info:
                    result_rows.append(
                        {
                            "SourceLink": info.source_url,
                            "VesselLink": info.details_url,
                            "Name": info.name,
                            "IMO": info.imo,
                            "MMSI": info.mmsi,
                            "Type": info.vtype,
                            "FetchMode": info.fetch_mode,
                        }
                    )
                else:
                    skipped_rows.append({"SourceLink": url, "Reason": reason or "skipped"})

            except Exception as e:
                skipped_rows.append({"SourceLink": url, "Reason": f"error: {e}"})

            time.sleep(random.uniform(args.sleep_min, args.sleep_max))

            if i % 50 == 0:
                print(f"[{i}/{total}] готово. result={len(result_rows)}, skipped={len(skipped_rows)}")

    finally:
        if pw:
            pw.close()

    out_result = pd.DataFrame(result_rows)
    out_skipped = pd.DataFrame(skipped_rows)

    with pd.ExcelWriter(args.output, engine="openpyxl") as writer:
        out_result.to_excel(writer, index=False, sheet_name="result")
        out_skipped.to_excel(writer, index=False, sheet_name="skipped")

    print(f"Готово: {args.output}")
    print(f"result={len(out_result)} | skipped={len(out_skipped)}")


if __name__ == "__main__":
    main()
