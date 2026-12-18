"""Polite, hardened HTTP client for https://open.ua.edu/ ASP.NET WebForms portal."""

from __future__ import annotations

import csv
from dataclasses import dataclass
import datetime as dt
from decimal import Decimal
import html as html_mod
import io
import random
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request

BASE_URL = "https://open.ua.edu/"
DEFAULT_USER_AGENT = (
    "OpenUAExpendituresCollector/0.2 "
    "(+https://github.com/knightpmarc/open_ua_expenditures)"
)
KNOWN_AGENCIES: tuple[str, ...] = (
    "THE UNIVERSITY OF ALABAMA",
    "UA SYSTEM OFFICE",
)

HIDDEN_FIELDS = (
    "__VIEWSTATE",
    "__VIEWSTATEGENERATOR",
    "__VIEWSTATEENCRYPTED",
    "__PREVIOUSPAGE",
)

MIN_ALLOWED_DELAY_SECONDS = 0.5
RETRYABLE_HTTP_CODES = frozenset({429, 500, 502, 503, 504})
DEFAULT_MAX_RESPONSE_BYTES = 100 * 1024 * 1024  # 100 MiB safety cap


@dataclass(frozen=True)
class ProbeResult:
    """Metadata discovered from an HTML search response."""

    start_date: dt.date
    end_date: dt.date
    agency: str
    has_results: bool
    search_total: Decimal | None
    import_dates: tuple[dt.datetime, ...]
    sample_min_seq: int | None
    search_html: str

    @property
    def primary_import_date(self) -> dt.datetime | None:
        return max(self.import_dates) if self.import_dates else None


def validate_https_url(url: str) -> str:
    """Ensure base URL uses HTTPS with an explicit network host."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise ValueError(f"Only HTTPS URLs with a valid host are allowed, got: {url!r}")
    return url


def parse_currency(raw: str) -> Decimal:
    """Parse currency strings like '$59,514,867.50', '($66.64)', or '-66.64'."""
    s = raw.replace("$", "").replace(",", "").strip()
    if not s:
        return Decimal("0.00")
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    return Decimal(s)


def parse_ua_datetime(raw: str) -> dt.datetime:
    """Parse UA timestamp strings like '12/1/2026 3:15:02 AM'."""
    s = raw.strip()
    for fmt in ("%m/%d/%Y %I:%M:%S %p", "%m/%d/%Y %H:%M:%S", "%m/%d/%Y"):
        try:
            return dt.datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"Unrecognized UA datetime format: {raw!r}")


def parse_ua_date(raw: str) -> dt.date:
    """Parse UA date strings like '11/2/2026 12:00:00 AM' or '11/2/2026'."""
    return parse_ua_datetime(raw).date()


def extract_hidden_fields(html_text: str) -> dict[str, str]:
    """Extract ASP.NET WebForms hidden ViewState fields."""
    out: dict[str, str] = {}
    for name in HIDDEN_FIELDS:
        m = re.search(rf'name="{re.escape(name)}"[^>]*value="([^"]*)"', html_text)
        out[name] = m.group(1) if m else ""
    return out


def parse_grid_rows(html_text: str) -> list[dict[str, str]]:
    """Parse visible and hidden columns from the ExpendituresGridView HTML table."""
    start = html_text.find('id="ExpendituresGridView"')
    if start == -1:
        return []
    end = html_text.find("</table>", start)
    if end == -1:
        return []
    table_html = html_text[start:end]

    headers = [
        html_mod.unescape(re.sub(r"<[^>]+>", "", h)).strip()
        for h in re.findall(r"<th[^>]*>(.*?)</th>", table_html, re.S)
    ]
    if not headers:
        return []

    rows: list[dict[str, str]] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", table_html, re.S):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)
        if len(tds) == len(headers):
            vals = [
                html_mod.unescape(re.sub(r"<[^>]+>", "", td))
                .replace("\xa0", "")
                .strip()
                for td in tds
            ]
            rows.append(dict(zip(headers, vals)))
    return rows


def extract_search_total(html_text: str) -> Decimal | None:
    """Extract the authoritative 'Search Total' displayed above the GridView."""
    m = re.search(
        r"Search Total:\s*</span>\s*<span[^>]*>\s*([^<]+)",
        html_text,
    )
    if not m:
        return None
    raw = html_mod.unescape(m.group(1)).strip()
    return parse_currency(raw) if raw else None


def clean_exported_csv(raw_csv: str) -> list[dict[str, str]]:
    """Clean open.ua.edu's malformed CSV (leading comma, trailing comma, lone ',' footer)."""
    reader = csv.reader(io.StringIO(raw_csv))
    try:
        header_raw = next(reader)
    except StopIteration:
        return []

    if header_raw and header_raw[0] == "":
        header = [h.strip() for h in header_raw[1:]]
        offset = 1
    else:
        header = [h.strip() for h in header_raw]
        offset = 0

    rows: list[dict[str, str]] = []
    width = len(header)
    for row in reader:
        cleaned = row[offset : offset + width]
        if len(cleaned) < width:
            cleaned.extend([""] * (width - len(cleaned)))
        if not any(cell.strip() for cell in cleaned):
            continue
        rows.append(dict(zip(header, cleaned)))
    return rows


class OpenUAClient:
    """Single-threaded, rate-limited client for querying and exporting from open.ua.edu."""

    def __init__(
        self,
        base_url: str = BASE_URL,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: int = 120,
        min_delay_seconds: float = 1.5,
        jitter_seconds: float = 0.4,
        max_retries: int = 3,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        self.base_url = validate_https_url(base_url)
        self.user_agent = user_agent
        self.timeout = timeout
        self.min_delay_seconds = max(min_delay_seconds, MIN_ALLOWED_DELAY_SECONDS)
        self.jitter_seconds = max(jitter_seconds, 0.0)
        self.max_retries = max(max_retries, 0)
        self.max_response_bytes = max_response_bytes
        self._ssl_context = ssl.create_default_context()
        self._last_request_monotonic: float | None = None
        self._cached_initial_html: str | None = None
        self.request_count = 0

    def _throttle(self) -> None:
        """Enforce polite pacing between consecutive HTTP requests."""
        if self._last_request_monotonic is not None:
            target = self.min_delay_seconds + random.uniform(0.0, self.jitter_seconds)
            elapsed = time.monotonic() - self._last_request_monotonic
            if elapsed < target:
                time.sleep(target - elapsed)
        self._last_request_monotonic = time.monotonic()

    def _open_with_retries(self, req: urllib.request.Request, timeout: int) -> str:
        """Execute an HTTPS request with throttling, bounded read, and backoff retries."""
        attempt = 0
        while True:
            self._throttle()
            self.request_count += 1
            try:
                with urllib.request.urlopen(
                    req, timeout=timeout, context=self._ssl_context
                ) as resp:
                    raw = resp.read(self.max_response_bytes + 1)
                    if len(raw) > self.max_response_bytes:
                        raise ValueError(
                            f"Response exceeded {self.max_response_bytes} byte safety limit"
                        )
                    return raw.decode("utf-8", errors="replace")
            except urllib.error.HTTPError as exc:
                if exc.code in RETRYABLE_HTTP_CODES and attempt < self.max_retries:
                    attempt += 1
                    retry_after = exc.headers.get("Retry-After") if exc.headers else None
                    if retry_after and retry_after.isdigit():
                        sleep_s = float(retry_after)
                    else:
                        sleep_s = (2**attempt) * 2.0 + random.uniform(0.0, 1.0)
                    time.sleep(sleep_s)
                    continue
                raise
            except (urllib.error.URLError, TimeoutError, OSError):
                if attempt < self.max_retries:
                    attempt += 1
                    sleep_s = (2**attempt) * 2.0 + random.uniform(0.0, 1.0)
                    time.sleep(sleep_s)
                    continue
                raise

    def _base_payload(
        self,
        html_text: str,
        start_date: dt.date,
        end_date: dt.date,
        agency: str = "",
        category_value: str = "ALL",
        category_name: str = "All Categories",
    ) -> dict[str, str]:
        return {
            "__EVENTTARGET": "",
            "__EVENTARGUMENT": "",
            **extract_hidden_fields(html_text),
            "ddlCategory": category_value,
            "ccddCategory_ClientState": f"{category_value}:::{category_name}",
            "Payee": "",
            "Payee_TextBoxWatermarkExtender_ClientState": "",
            "Date": start_date.strftime("%m/%d/%Y"),
            "TextBoxWatermarkExtender7_ClientState": "",
            "Date2": end_date.strftime("%m/%d/%Y"),
            "TextBoxWatermarkExtender8_ClientState": "",
            "Amount": "",
            "TextBoxWatermarkExtender6_ClientState": "",
            "TransactionNumber": "",
            "TextBoxWatermarkExtender3_ClientState": "",
            "Agency": agency,
            "TextBoxWatermarkExtender1_ClientState": "",
            "FundingSource": "",
            "TextBoxWatermarkExtender2_ClientState": "",
            "PONumber": "",
            "TextBoxWatermarkExtender4_ClientState": "",
            "CheckNo": "",
            "TextBoxWatermarkExtender5_ClientState": "",
            "CompareValidator1_ValidatorCalloutExtender_ClientState": "",
        }

    def _get_initial_html(self, force_refresh: bool = False) -> str:
        """Fetch initial page HTML once and cache its stateless ViewState."""
        if self._cached_initial_html is None or force_refresh:
            req = urllib.request.Request(
                self.base_url,
                headers={"User-Agent": self.user_agent},
                method="GET",
            )
            self._cached_initial_html = self._open_with_retries(req, timeout=30)
        return self._cached_initial_html

    def _post(self, payload: dict[str, str], timeout: int | None = None) -> str:
        data = urllib.parse.urlencode(payload).encode("utf-8")
        req = urllib.request.Request(
            self.base_url,
            data=data,
            headers={
                "User-Agent": self.user_agent,
                "Content-Type": "application/x-www-form-urlencoded",
                "Referer": self.base_url,
            },
            method="POST",
        )
        return self._open_with_retries(req, timeout=timeout or self.timeout)

    def probe(
        self,
        start_date: dt.date,
        end_date: dt.date,
        agency: str = "",
    ) -> ProbeResult:
        """Run a Search POST (reusing cached initial ViewState) to inspect totals & import dates."""
        init_html = self._get_initial_html()
        payload = self._base_payload(init_html, start_date, end_date, agency=agency)
        payload["btnSearch"] = "Search"
        try:
            search_html = self._post(payload)
        except urllib.error.HTTPError:
            # Refresh initial ViewState once in case the cached token became stale.
            init_html = self._get_initial_html(force_refresh=True)
            payload = self._base_payload(init_html, start_date, end_date, agency=agency)
            payload["btnSearch"] = "Search"
            search_html = self._post(payload)

        has_results = "ExpendituresGridView$ctl01$btnExport2" in search_html
        search_total = extract_search_total(search_html) if has_results else None
        grid_rows = parse_grid_rows(search_html) if has_results else []

        import_dates = sorted(
            {
                parse_ua_datetime(r["EXPENDITURES_IMPORT_DATE"])
                for r in grid_rows
                if r.get("EXPENDITURES_IMPORT_DATE")
            }
        )
        seqs = [
            int(r["EXPENDITURES_SEQ"])
            for r in grid_rows
            if r.get("EXPENDITURES_SEQ", "").isdigit()
        ]

        return ProbeResult(
            start_date=start_date,
            end_date=end_date,
            agency=agency,
            has_results=has_results,
            search_total=search_total,
            import_dates=tuple(import_dates),
            sample_min_seq=min(seqs) if seqs else None,
            search_html=search_html,
        )

    def export_csv(self, probe_result: ProbeResult) -> list[dict[str, str]]:
        """Run Step 3 (Export to CSV POST) using the ViewState from a ProbeResult."""
        if not probe_result.has_results:
            return []
        payload = self._base_payload(
            probe_result.search_html,
            probe_result.start_date,
            probe_result.end_date,
            agency=probe_result.agency,
        )
        payload["ExpendituresGridView$ctl01$btnExport2"] = "Export to CSV"
        raw_csv = self._post(payload, timeout=max(self.timeout, 180))
        return clean_exported_csv(raw_csv)
