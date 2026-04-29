"""
IDSA – Intelligent Data Strategy Advisor  (v3 — Deployment-Safe)
=================================================================
Streamlit in Snowflake application.

DEPLOYMENT NOTE:
  Streamlit in Snowflake only supports a single .py file upload.
  This file is fully self-contained — scraper logic is embedded
  in the _ScraperModule class below (clearly separated from app logic).
  If scraper.py exists in the same directory (local dev), it is imported
  automatically; otherwise the inline implementation is used seamlessly.

What's in v3:
  • Structured Final-Report table  – Report tab renders a rich HTML
    summary table (User Config + Top Tool + Source Connectors).
  • Source Connectors column       – Dedicated comparison dimension;
    LLM returns connectors relevant to the user's data sources.
  • Refresh Data button            – Re-scrapes all vendor docs,
    truncates RAW_ETL_KNOWLEDGE, inserts fresh rows.
  • Deployment-safe imports        – No ModuleNotFoundError on Snowflake.

packages.txt (Streamlit in Snowflake):
    fpdf2
    snowflake-ml-python
    requests
    beautifulsoup4
"""

# ── Standard library ──────────────────────────────────────────────────────────
import json
import uuid
import time
import logging
from datetime import datetime
from typing import List, Dict, Optional, Callable, Tuple

# ── Third-party ───────────────────────────────────────────────────────────────
import requests
import streamlit as st
import pandas as pd
from bs4 import BeautifulSoup
from fpdf import FPDF

# ── Snowflake ─────────────────────────────────────────────────────────────────
from snowflake.snowpark.context import get_active_session
import snowflake.snowpark.functions as F

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.WARNING)
log = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 1: SCRAPER MODULE
#    This block mirrors scraper.py exactly.
#    First tries to import from scraper.py (local dev / multi-file deploy).
#    Falls back to the inline implementation for Streamlit in Snowflake.
# ══════════════════════════════════════════════════════════════════════════════

# ── Scrape targets (single source of truth) ───────────────────────────────────
SCRAPE_TARGETS: List[Dict] = [
    {"site": "Snowflake",          "url": "https://docs.snowflake.com/en/user-guide/data-load-overview",          "category": "architecture"},
    {"site": "Snowflake",          "url": "https://docs.snowflake.com/en/user-guide/data-pipelines-intro",        "category": "architecture"},
    {"site": "Snowflake",          "url": "https://docs.snowflake.com/en/guides-overview-loading",                "category": "connectors"},
    {"site": "Snowflake",          "url": "https://www.snowflake.com/en/data-cloud/pricing-options/",             "category": "pricing"},
    {"site": "Fivetran",           "url": "https://www.fivetran.com/blog/what-is-etl",                            "category": "architecture"},
    {"site": "Fivetran",           "url": "https://www.fivetran.com/connectors",                                  "category": "connectors"},
    {"site": "dbt",                "url": "https://docs.getdbt.com/docs/introduction",                           "category": "architecture"},
    {"site": "Airbyte",            "url": "https://docs.airbyte.com/understanding-airbyte/high-level-view",      "category": "architecture"},
    {"site": "Airbyte",            "url": "https://airbyte.com/pricing",                                         "category": "pricing"},
    {"site": "AWS Glue",           "url": "https://aws.amazon.com/glue/pricing/",                                 "category": "pricing"},
    {"site": "AWS Glue",           "url": "https://aws.amazon.com/glue/features/",                                "category": "architecture"},
    {"site": "Azure Data Factory", "url": "https://azure.microsoft.com/en-us/products/data-factory",             "category": "architecture"},
    {"site": "Informatica",        "url": "https://www.informatica.com/products/data-integration.html",          "category": "architecture"},
    {"site": "Stitch",             "url": "https://www.stitchdata.com/pricing/",                                  "category": "pricing"},
]

_SCRAPE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}
_REQUEST_TIMEOUT = 15
_DELAY_IN_APP    = 1


def _fetch_page(url: str) -> Optional[BeautifulSoup]:
    """Fetch URL and return BeautifulSoup, or None on failure."""
    try:
        resp = requests.get(url, headers=_SCRAPE_HEADERS, timeout=_REQUEST_TIMEOUT)
        resp.raise_for_status()
        return BeautifulSoup(resp.text, "html.parser")
    except requests.RequestException as e:
        log.warning("Failed to fetch %s → %s", url, e)
        return None


def _make_row(url, site, category, heading, content) -> Dict:
    return {
        "SOURCE_URL":  url[:2000],
        "SOURCE_SITE": site[:200],
        "HEADING":     heading[:1000],
        "CONTENT":     content,
        "CATEGORY":    category[:200],
        "SCRAPED_AT":  datetime.utcnow(),
    }


def _extract_text_blocks(soup: BeautifulSoup, url: str,
                          site: str, category: str) -> List[Dict]:
    """Extract heading + paragraph pairs from a parsed HTML page."""
    rows: List[Dict] = []
    current_heading  = "Introduction"
    buffer: List[str] = []

    for tag in soup.find_all(["h1", "h2", "h3", "h4", "p", "li"]):
        text = tag.get_text(separator=" ", strip=True)
        if not text or len(text) < 20:
            continue
        if tag.name in ("h1", "h2", "h3", "h4"):
            if buffer:
                rows.append(_make_row(url, site, category, current_heading, " ".join(buffer)))
                buffer = []
            current_heading = text[:500]
        else:
            buffer.append(text)
        if sum(len(b) for b in buffer) > 600:
            rows.append(_make_row(url, site, category, current_heading, " ".join(buffer)))
            buffer = []

    if buffer:
        rows.append(_make_row(url, site, category, current_heading, " ".join(buffer)))
    return rows


def scrape_all_targets(
    progress_callback: Optional[Callable[[int, int, str, str], None]] = None,
    crawl_delay: float = _DELAY_IN_APP,
) -> Tuple[List[Dict], List[str]]:
    """
    Scrape every URL in SCRAPE_TARGETS.

    Parameters
    ----------
    progress_callback : callable, optional
        Called as (current_index, total, site_name, status_msg) after each URL.
    crawl_delay : float
        Seconds to sleep between requests.

    Returns
    -------
    (rows, log_lines) where rows are ready for Snowflake insertion.
    """
    all_rows:  List[Dict] = []
    log_lines: List[str]  = []
    total = len(SCRAPE_TARGETS)

    for i, target in enumerate(SCRAPE_TARGETS, 1):
        url, site, category = target["url"], target["site"], target["category"]

        if progress_callback:
            progress_callback(i, total, site, f"Scraping [{i}/{total}]  {site}…")

        soup = _fetch_page(url)
        if soup is None:
            msg = f"⚠️  [{site}] Failed to fetch: {url}"
            log_lines.append(msg)
            continue

        rows = _extract_text_blocks(soup, url, site, category)
        msg  = (f"✅  [{site}] Extracted {len(rows)} chunks ({category})"
                if rows else f"ℹ️  [{site}] No usable content.")
        log_lines.append(msg)
        all_rows.extend(rows)
        time.sleep(crawl_delay)

    log_lines.append(f"\n📊  **Total chunks scraped: {len(all_rows)}** across {total} URLs")
    return all_rows, log_lines


# Try to import from external scraper.py (local dev / multi-file deploy).
# If unavailable (Streamlit in Snowflake single-file mode), the inline
# definitions above are already in scope — no error is raised.
try:
    from scraper import scrape_all_targets as _ext_scrape, SCRAPE_TARGETS as _ext_targets  # noqa: F811
    scrape_all_targets = _ext_scrape   # prefer external module when available
    SCRAPE_TARGETS     = _ext_targets
    log.info("scraper.py found — using external scraper module.")
except ModuleNotFoundError:
    log.info("scraper.py not found — using inline scraper implementation.")


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 2: APP CONSTANTS
# ══════════════════════════════════════════════════════════════════════════════

APP_TITLE      = "Intelligent Data Strategy Advisor"
CORTEX_MODEL   = "mistral-large"

# Webhook URL for remote scraper (set this to your ngrok URL)
# Format: https://<your-ngrok-url>
# If empty, scraper button will be disabled
SCRAPER_WEBHOOK_URL = ""  # e.g., "https://abc123.ngrok.io"
GEMINI_MODEL   = "gemini-1.5-pro"
SEARCH_SERVICE = "IDSA_DB.IDSA_SCHEMA.IDSA_SEARCH_SERVICE"
SEARCH_LIMIT   = 8
MAX_CTX_CHARS  = 6000
SESSION_TABLE  = "IDSA_DB.IDSA_SCHEMA.USER_SESSIONS"
KB_TABLE       = "IDSA_DB.IDSA_SCHEMA.RAW_ETL_KNOWLEDGE"

# PDF layout
PDF_PAGE_W   = 210
PDF_L_MARGIN = 10
PDF_R_MARGIN = 10
PDF_USABLE_W = PDF_PAGE_W - PDF_L_MARGIN - PDF_R_MARGIN
PDF_KV_KEY_W = 55
PDF_KV_VAL_W = PDF_USABLE_W - PDF_KV_KEY_W

DATA_SOURCE_OPTIONS = [
    "Salesforce (CRM)", "MySQL / PostgreSQL", "SQL Server", "Oracle DB",
    "MongoDB", "Website Clickstream / Logs", "REST APIs", "CSV / Excel Files",
    "AWS S3", "Azure Blob Storage", "Google Cloud Storage", "Google Analytics",
    "SAP ERP", "HubSpot", "Stripe / Payment Systems", "Custom / Other",
]

ETL_TOOLS = [
    "Fivetran", "Airbyte (OSS)", "AWS Glue", "Azure Data Factory", "dbt",
    "Informatica", "Talend", "Stitch", "Matillion",
    "Snowflake Snowpipe", "Python (custom)",
]

# Comparison table row order — "Source Connectors" is a new dedicated dimension
COMPARISON_DIMENSIONS = [
    "Vendor Type",
    "Open Source",
    "Official URL",
    "Pricing Model",
    "Est. Cost/Mo",
    "Free Tier",
    "Latency",
    "Connector Count",
    "Source Connectors",    # ← NEW: lists key connectors for user's data sources
    "Transformation",
    "Setup Complexity",
    "Data Volume Cap",
    "Deployment",
    "Compliance",
    "Best For Team",
    "Why It Fits",
]

# ── CSS (comparison table + report summary table) ─────────────────────────────
TABLE_CSS = """
<style>
/* ── Comparison table wrapper ── */
.tool-comparison-wrapper { margin: 12px 0 24px 0; }
.tool-comparison-wrapper h2 {
    font-size: 1.25rem; font-weight: 700; color: #1a1a2e;
    margin: 0 0 4px 0; letter-spacing: 0.3px;
}
.tool-comparison-wrapper .subtitle {
    font-size: 0.88rem; color: #546e7a; margin-bottom: 16px;
}

/* ── Comparison table ── */
.tool-table {
    width: 100%; border-collapse: collapse; font-size: 0.875rem;
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
}
.tool-table thead tr th {
    background: #1a2744; color: #fff; font-weight: 700;
    padding: 10px 14px; text-align: left; border: 1px solid #2d3a5e;
}
.tool-table thead tr th:first-child { width: 170px; min-width: 150px; }
.tool-table tbody tr td {
    padding: 9px 14px; vertical-align: top;
    border: 1px solid #dee2e6; color: #212529; line-height: 1.5;
}
.tool-table tbody tr:nth-child(even) td { background-color: #f8f9fa; }
.tool-table tbody tr:nth-child(odd)  td { background-color: #ffffff; }
.tool-table tbody tr td:first-child {
    font-weight: 700; color: #1a2744; background-color: #f0f4ff !important;
}
/* Source Connectors row highlight */
.tool-table tbody tr.row-connectors td {
    background-color: #e8f4fd !important;
    border-top: 2px solid #1976d2; border-bottom: 2px solid #1976d2;
}
.tool-table tbody tr.row-connectors td:first-child {
    background-color: #bbdefb !important; color: #0d47a1;
}
.tool-table tbody tr:hover td { background-color: #e8f0fe !important; }

/* ── Final Report summary table ── */
.report-summary-table {
    width: 100%; border-collapse: collapse; margin-bottom: 20px;
    font-size: 0.9rem;
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
}
.report-summary-table thead th {
    background: #0d47a1; color: #fff; font-weight: 700;
    padding: 10px 16px; text-align: left; border: 1px solid #1565c0;
}
.report-summary-table tbody tr td {
    padding: 9px 16px; border: 1px solid #dee2e6; vertical-align: top;
}
.report-summary-table tbody tr td:first-child {
    font-weight: 700; color: #1a2744;
    background-color: #f0f4ff; width: 210px;
}
.report-summary-table .section-header td {
    background: #f0f4ff !important; font-weight: 700;
    color: #1a2744; padding: 8px 16px;
}
.report-summary-table tbody tr:nth-child(even) td:not(:first-child) {
    background-color: #f8f9fa;
}
.report-summary-table tbody tr.highlight td {
    background-color: #e8f4fd !important;
}
.report-summary-table tbody tr.highlight td:first-child {
    background-color: #bbdefb !important; color: #0d47a1;
}
</style>
"""


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 3: SESSION BOOTSTRAP
# ══════════════════════════════════════════════════════════════════════════════

def init_session():
    defaults = {
        "session_id":      str(uuid.uuid4()),
        "messages":        [],
        "user_config":     {},
        "last_report":     "",
        "gemini_key":      "",
        "use_gemini":      False,
        "comparison_data": None,
        "refresh_status":  "",
    }
    for k, v in defaults.items():
        if k not in st.session_state:
            st.session_state[k] = v


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 4: SNOWFLAKE HELPERS
# ══════════════════════════════════════════════════════════════════════════════

@st.cache_resource
def get_snowpark_session():
    return get_active_session()


def cortex_search(query: str) -> str:
    session = get_snowpark_session()
    try:
        result = session.sql(f"""
            SELECT PARSE_JSON(
                SNOWFLAKE.CORTEX.SEARCH_PREVIEW(
                    '{SEARCH_SERVICE}',
                    OBJECT_CONSTRUCT(
                        'query',   '{query.replace("'", "''")}',
                        'columns', ARRAY_CONSTRUCT('HEADING','CONTENT','SOURCE_SITE','CATEGORY'),
                        'limit',   {SEARCH_LIMIT}
                    )::VARCHAR
                )
            ) AS RESULTS
        """).collect()
        if not result:
            return ""
        raw = result[0]["RESULTS"]
        if isinstance(raw, str):
            raw = json.loads(raw)
        parts = [
            f"[{c.get('SOURCE_SITE','')}] {c.get('HEADING','')}\n{c.get('CONTENT','')}"
            for c in raw.get("results", [])
        ]
        return "\n\n---\n\n".join(parts)[:MAX_CTX_CHARS]
    except Exception as e:
        log.warning("Cortex Search failed: %s", e)
        return ""


def cortex_llm(prompt: str) -> str:
    session = get_snowpark_session()
    try:
        result = session.sql(f"""
            SELECT SNOWFLAKE.CORTEX.COMPLETE('{CORTEX_MODEL}', $$ {prompt} $$) AS RESPONSE
        """).collect()
        return result[0]["RESPONSE"]
    except Exception as e:
        return f"[Cortex LLM error: {e}]"


def save_session(session_id: str, config: dict, messages: list, report: str):
    session = get_snowpark_session()
    try:
        session.sql(f"""
            MERGE INTO {SESSION_TABLE} AS tgt
            USING (SELECT '{session_id}' AS SESSION_ID) AS src
            ON tgt.SESSION_ID = src.SESSION_ID
            WHEN MATCHED THEN UPDATE SET
                USER_INPUTS  = PARSE_JSON('{json.dumps(config).replace("'","''")}'),
                CHAT_HISTORY = PARSE_JSON('{json.dumps(messages).replace("'","''")}'),
                LAST_REPORT  = '{report.replace("'","''")}',
                UPDATED_AT   = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT
                (SESSION_ID, USER_INPUTS, CHAT_HISTORY, LAST_REPORT)
            VALUES ('{session_id}',
                PARSE_JSON('{json.dumps(config).replace("'","''")}'),
                PARSE_JSON('{json.dumps(messages).replace("'","''")}'),
                '{report.replace("'","''")}')
        """).collect()
    except Exception as e:
        log.warning("Session save failed: %s", e)


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 5: LLM ROUTING (GEMINI / CORTEX)
# ══════════════════════════════════════════════════════════════════════════════

def gemini_generate(prompt: str, api_key: str) -> str:
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_MODEL}:generateContent?key={api_key}"
    )
    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.3, "maxOutputTokens": 3000},
    }
    try:
        resp = requests.post(url, json=payload, timeout=45)
        resp.raise_for_status()
        candidates = resp.json().get("candidates", [])
        if candidates:
            return candidates[0]["content"]["parts"][0]["text"].strip()
        return "[Gemini returned no candidates]"
    except requests.RequestException as e:
        return f"[Gemini API error: {e}]"


def call_llm(prompt: str) -> str:
    """Route to Gemini or Cortex depending on session state."""
    if st.session_state.use_gemini and st.session_state.gemini_key:
        return gemini_generate(prompt, st.session_state.gemini_key)
    return cortex_llm(prompt)


def generate_response(user_query: str, config: dict) -> str:
    ctx         = cortex_search(user_query)
    sources_str = ", ".join(config.get("sources", ["Not specified"]))
    prompt = f"""You are the Intelligent Data Strategy Advisor (IDSA), a senior data engineering expert.
Your role is to recommend ETL/ELT pipelines, tools, and architecture for moving data into Snowflake.

## User Profile
- Data Sources: {sources_str}
- Data Volume: {config.get("data_volume", "Not specified")}
- Latency Requirement: {config.get("latency", "Not specified")}
- Budget Tier: {config.get("budget", "Not specified")}

## Retrieved Knowledge Base Context
{ctx if ctx else "(No additional context retrieved; rely on your expertise)"}

## User Question
{user_query}

## Instructions
Provide a structured, expert recommendation. Cover tool recommendations, architecture design,
connector mapping, pricing insights, and cost optimisation tips. Be specific and actionable.
Use markdown headers and bullet points. Always mention trade-offs between options.
"""
    return call_llm(prompt)


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 6: TOOL COMPARISON (with Source Connectors)
# ══════════════════════════════════════════════════════════════════════════════

def generate_tool_comparison(sources: List[str], volume: str,
                              latency: str, budget: str) -> Optional[Dict]:
    """
    Ask the LLM to return a JSON comparison of the top-3 ETL tools.
    Includes 'Source Connectors' dimension relevant to the user's sources.
    Returns a dict or None on parse failure.
    """
    ctx         = cortex_search(
        f"ETL tool comparison pricing connectors {' '.join(sources)} Snowflake"
    )
    sources_str = ", ".join(sources) if sources else "general"

    prompt = f"""You are an ETL expert. Based on the user profile below, select the TOP 3 most suitable
ETL/ELT tools for moving data into Snowflake and return a JSON comparison.

User Profile:
- Data Sources: {sources_str}
- Data Volume / Day: {volume}
- Latency Requirement: {latency}
- Budget Tier: {budget}

Reference Context:
{ctx if ctx else "(use your expert knowledge)"}

Return ONLY a valid JSON object — no markdown, no explanation, no code fences.
The JSON must have exactly this structure:

{{
  "tools": ["ToolName1", "ToolName2", "ToolName3"],
  "comparison": {{
    "Vendor Type":       {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Open Source":       {{"ToolName1": "Yes/No", "ToolName2": "...", "ToolName3": "..."}},
    "Official URL":      {{"ToolName1": "https://...", "ToolName2": "https://...", "ToolName3": "https://..."}},
    "Pricing Model":     {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Est. Cost/Mo":      {{"ToolName1": "$...", "ToolName2": "$...", "ToolName3": "$..."}},
    "Free Tier":         {{"ToolName1": "Yes/No + detail", "ToolName2": "...", "ToolName3": "..."}},
    "Latency":           {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Connector Count":   {{"ToolName1": "e.g. 500+", "ToolName2": "...", "ToolName3": "..."}},
    "Source Connectors": {{"ToolName1": "Comma-separated connectors matching user sources above", "ToolName2": "...", "ToolName3": "..."}},
    "Transformation":    {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Setup Complexity":  {{"ToolName1": "Low/Medium/High", "ToolName2": "...", "ToolName3": "..."}},
    "Data Volume Cap":   {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Deployment":        {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Compliance":        {{"ToolName1": "e.g. SOC 2, HIPAA, GDPR", "ToolName2": "...", "ToolName3": "..."}},
    "Best For Team":     {{"ToolName1": "...", "ToolName2": "...", "ToolName3": "..."}},
    "Why It Fits":       {{"ToolName1": "2-3 sentence explanation.", "ToolName2": "...", "ToolName3": "..."}}
  }}
}}
"""
    raw = call_llm(prompt)

    for fence in ("```json", "```JSON", "```"):
        raw = raw.replace(fence, "")
    raw   = raw.strip()
    start = raw.find("{")
    end   = raw.rfind("}") + 1
    if start == -1 or end == 0:
        return None
    try:
        return json.loads(raw[start:end])
    except json.JSONDecodeError:
        return None


def render_comparison_table(data: Dict) -> str:
    """
    Build the full HTML comparison table:
      Dimension | Tool-A | Tool-B | Tool-C
    Source Connectors row is highlighted in blue.
    """
    tools = data.get("tools", [])
    comp  = data.get("comparison", {})

    header_cells = "".join(f"<th>{t}</th>" for t in tools)
    header       = f"<tr><th>Dimension</th>{header_cells}</tr>"

    rows_html = ""
    for dim in COMPARISON_DIMENSIONS:
        row_data  = comp.get(dim, {})
        row_class = 'class="row-connectors"' if dim == "Source Connectors" else ""
        cells     = "".join(f"<td>{row_data.get(t, '—')}</td>" for t in tools)
        rows_html += f"<tr {row_class}><td>{dim}</td>{cells}</tr>"

    return f"""
<div class="tool-comparison-wrapper">
  <h2>TOOL COMPARISON</h2>
  <p class="subtitle">
    Side-by-side analysis of the three recommended tools across all key dimensions.
    The <strong>Source Connectors</strong> row (highlighted in blue) lists the connectors
    relevant to your selected data sources.
  </p>
  <table class="tool-table">
    <thead>{header}</thead>
    <tbody>{rows_html}</tbody>
  </table>
</div>
"""


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 7: STRUCTURED FINAL REPORT TABLE
# ══════════════════════════════════════════════════════════════════════════════

def render_final_report_table(config: dict, comparison_data: Optional[Dict]) -> str:
    """
    Build a structured HTML summary table for the Report tab.
    Layout:  Category | Details
    Sections: Report Info / User Configuration / Top Recommendation
    Source Connectors row is highlighted.
    """
    sources = ", ".join(config.get("sources", [])) or "Not specified"
    volume  = config.get("data_volume", "Not specified")
    latency = config.get("latency",    "Not specified")
    budget  = config.get("budget",     "Not specified")
    ptool   = ", ".join(config.get("preferred_tools", [])) or "No preference"
    notes   = config.get("notes", "") or "None"
    ts      = datetime.now().strftime("%d %b %Y  %H:%M")

    # Tool snapshot
    top_tool, top_cost     = "—", "—"
    top_connectors         = "—"
    top_deployment         = "—"
    top_compliance         = "—"
    top_complexity         = "—"
    top_pricing            = "—"
    all_tools_str          = "—"

    if comparison_data:
        tools = comparison_data.get("tools", [])
        comp  = comparison_data.get("comparison", {})
        if tools:
            top_tool       = tools[0]
            all_tools_str  = " · ".join(tools)
            top_cost       = comp.get("Est. Cost/Mo",      {}).get(top_tool, "—")
            top_connectors = comp.get("Source Connectors", {}).get(top_tool, "—")
            top_deployment = comp.get("Deployment",        {}).get(top_tool, "—")
            top_compliance = comp.get("Compliance",        {}).get(top_tool, "—")
            top_complexity = comp.get("Setup Complexity",  {}).get(top_tool, "—")
            top_pricing    = comp.get("Pricing Model",     {}).get(top_tool, "—")

    def _row(label: str, value: str, highlight: bool = False) -> str:
        cls = ' class="highlight"' if highlight else ""
        return f"<tr{cls}><td>{label}</td><td>{value}</td></tr>"

    def _section_header(title: str) -> str:
        return (
            f"<tr class='section-header'>"
            f"<td colspan='2'>{title}</td>"
            f"</tr>"
        )

    rows_html = "".join([
        _section_header("📄 Report Information"),
        _row("Report Generated",         ts),
        _row("Session ID",               st.session_state.get("session_id", "N/A")),
        _row("LLM Engine",               "Gemini 1.5 Pro" if st.session_state.use_gemini else "Cortex mistral-large"),
        _section_header("📦 User Configuration"),
        _row("Data Sources Selected",    sources),
        _row("Data Volume / Day",        volume),
        _row("Latency Requirement",      latency),
        _row("Budget Tier",              budget),
        _row("Preferred Tools",          ptool),
        _row("Special Notes",            notes),
        _section_header("🏆 Top Recommendation"),
        _row("Evaluated Tools",          all_tools_str),
        _row("Top Recommended Tool",     f"<strong>{top_tool}</strong>"),
        _row("Pricing Model",            top_pricing),
        _row("Estimated Monthly Cost",   top_cost),
        _row("Source Connectors",        top_connectors, highlight=True),
        _row("Deployment",               top_deployment),
        _row("Compliance",               top_compliance),
        _row("Setup Complexity",         top_complexity),
    ])

    return f"""
<div>
  <table class="report-summary-table">
    <thead><tr><th>Category</th><th>Details</th></tr></thead>
    <tbody>{rows_html}</tbody>
  </table>
</div>
"""


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 8: REFRESH DATA — calls scrape_all_targets (inline or external)
# ══════════════════════════════════════════════════════════════════════════════

@st.cache_data(ttl=60)
def check_scraper_health() -> bool:
    """Check if scraper webhook is online (cached 60s)."""
    if not SCRAPER_WEBHOOK_URL:
        return False
    try:
        resp = requests.get(
            f"{SCRAPER_WEBHOOK_URL}/health",
            timeout=5,
        )
        return resp.status_code == 200
    except Exception:
        return False


def refresh_knowledge_base(progress_placeholder) -> str:
    """
    Call remote scraper via webhook to refresh knowledge base.
    Returns a human-readable log string.
    """
    if not SCRAPER_WEBHOOK_URL:
        return "❌ SCRAPER_WEBHOOK_URL not configured. Set it to your ngrok URL."
    
    log_lines = []
    
    try:
        progress_placeholder.info(f"🌐 Calling scraper at {SCRAPER_WEBHOOK_URL}/refresh…")
        resp = requests.post(
            f"{SCRAPER_WEBHOOK_URL}/refresh",
            timeout=120,
            json={},
        )
        
        if resp.status_code != 200:
            error_msg = f"Webhook returned status {resp.status_code}"
            log_lines.append(f"❌ {error_msg}")
            try:
                error_detail = resp.json().get("error", "")
                if error_detail:
                    log_lines.append(f"   Details: {error_detail}")
            except Exception:
                pass
            return "\n".join(log_lines)
        
        result = resp.json()
        if result.get("status") == "success":
            rows_inserted = result.get("rows_inserted", 0)
            log_lines.append(f"✅ Scraper completed successfully")
            log_lines.append(f"   Rows inserted: {rows_inserted}")
        else:
            log_lines.append(f"❌ Scraper failed: {result.get('error', 'Unknown error')}")
        
        # Append scraper logs
        if "log" in result:
            log_lines.extend(result.get("log", []))
        
        # Invalidate comparison cache
        st.session_state.comparison_data = None
        
        return "\n".join(log_lines)
        
    except requests.Timeout:
        msg = "Request timed out after 120 seconds"
        log_lines.append(f"❌ {msg}")
        log_lines.append("   Make sure scraper.py --serve is running on your Mac")
        return "\n".join(log_lines)
    except requests.ConnectionError:
        msg = "Could not reach scraper. Make sure:"
        log_lines.append(f"❌ {msg}")
        log_lines.append("   1. scraper.py --serve is running on your Mac")
        log_lines.append("   2. ngrok is running (ngrok http 8000)")
        log_lines.append(f"   3. SCRAPER_WEBHOOK_URL is set to your current ngrok URL")
        return "\n".join(log_lines)
    except Exception as e:
        log_lines.append(f"❌ Error: {str(e)}")
        return "\n".join(log_lines)




# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 9: PDF REPORT BUILDER
# ══════════════════════════════════════════════════════════════════════════════

def _safe(text: str) -> str:
    """Sanitise Unicode for FPDF latin-1 output."""
    for src, dst in {
        "\u2013": "-", "\u2014": "-", "\u2019": "'", "\u2018": "'",
        "\u201c": '"', "\u201d": '"', "\u2192": "->", "\u2022": "*",
        "\u2026": "...",
    }.items():
        text = text.replace(src, dst)
    return text.encode("latin-1", errors="replace").decode("latin-1")


class IDSAReportPDF(FPDF):
    BRAND_PRIMARY = (13, 71, 161)
    BRAND_ACCENT  = (30, 136, 229)
    BRAND_DARK    = (21, 21, 21)
    BRAND_LIGHT   = (245, 248, 255)

    def header(self):
        self.set_fill_color(*self.BRAND_PRIMARY)
        self.rect(0, 0, 210, 18, "F")
        self.set_font("Helvetica", "B", 11)
        self.set_text_color(255, 255, 255)
        self.set_y(4)
        self.cell(0, 10, "IDSA - Intelligent Data Strategy Advisor", align="C")
        self.ln(14)
        self.set_text_color(*self.BRAND_DARK)

    def footer(self):
        self.set_y(-14)
        self.set_font("Helvetica", "I", 8)
        self.set_text_color(120, 120, 120)
        ts = datetime.now().strftime("%d %b %Y  %H:%M")
        self.cell(0, 8, f"Generated by IDSA  -  {ts}  -  Page {self.page_no()}", align="C")

    def section_title(self, title: str):
        self.set_x(PDF_L_MARGIN)
        self.set_fill_color(*self.BRAND_ACCENT)
        self.set_text_color(255, 255, 255)
        self.set_font("Helvetica", "B", 11)
        self.cell(PDF_USABLE_W, 8, "  " + _safe(title), fill=True, ln=True)
        self.ln(2)
        self.set_text_color(*self.BRAND_DARK)

    def body_text(self, text: str, font_size: int = 10):
        self.set_font("Helvetica", size=font_size)
        for line in text.split("\n"):
            self.set_x(PDF_L_MARGIN)
            self.multi_cell(PDF_USABLE_W, 5, _safe(line))
        self.ln(1)

    def kv_row(self, key: str, value: str, highlight: bool = False):
        self.set_fill_color(187, 222, 251) if highlight else self.set_fill_color(255, 255, 255)
        self.set_x(PDF_L_MARGIN)
        self.set_font("Helvetica", "B", 10)
        self.cell(PDF_KV_KEY_W, 6, _safe(key) + ":", fill=highlight, ln=False)
        self.set_font("Helvetica", size=10)
        self.multi_cell(PDF_KV_VAL_W, 6, _safe(str(value) or "Not specified"), fill=highlight)


def build_pdf(config: dict, messages: list,
              report_text: str, comparison_data: Optional[Dict]) -> bytes:
    pdf = IDSAReportPDF()
    pdf.set_margins(PDF_L_MARGIN, 10, PDF_R_MARGIN)
    pdf.set_auto_page_break(auto=True, margin=20)
    pdf.add_page()

    # Cover
    pdf.set_fill_color(*IDSAReportPDF.BRAND_LIGHT)
    pdf.rect(10, 22, PDF_USABLE_W, 38, "F")
    pdf.set_xy(15, 25)
    pdf.set_font("Helvetica", "B", 18)
    pdf.set_text_color(*IDSAReportPDF.BRAND_PRIMARY)
    pdf.cell(0, 10, "Data Pipeline Strategy Report", ln=True)
    pdf.set_xy(15, 36)
    pdf.set_font("Helvetica", size=10)
    pdf.set_text_color(80, 80, 80)
    pdf.cell(0, 6, f"Generated: {datetime.now().strftime('%A, %d %B %Y  %H:%M')}", ln=True)
    pdf.set_xy(15, 44)
    pdf.cell(0, 6, f"Session ID: {st.session_state.get('session_id', 'N/A')}", ln=True)
    pdf.ln(22)

    # Section 1 – User Config
    pdf.section_title("1. User Configuration")
    pdf.kv_row("Data Sources",    ", ".join(config.get("sources", [])) or "Not specified")
    pdf.kv_row("Data Volume",     config.get("data_volume", "Not specified"))
    pdf.kv_row("Latency",         config.get("latency", "Not specified"))
    pdf.kv_row("Budget Tier",     config.get("budget", "Not specified"))
    pdf.kv_row("Preferred Tools", ", ".join(config.get("preferred_tools", [])) or "No preference")
    pdf.kv_row("Special Notes",   config.get("notes", "") or "None")
    pdf.ln(4)

    # Section 2 – Final Strategy Summary (structured table rows)
    pdf.section_title("2. Final Strategy Summary")
    pdf.set_font("Helvetica", "I", 9)
    pdf.set_x(PDF_L_MARGIN)
    pdf.multi_cell(PDF_USABLE_W, 5,
        _safe("Structured snapshot of the top recommended tool from Tool Comparison."))
    pdf.ln(3)

    if comparison_data:
        tools = comparison_data.get("tools", [])
        comp  = comparison_data.get("comparison", {})
        top   = tools[0] if tools else "N/A"
        entries = [
            ("Evaluated Tools",      " / ".join(tools),                                False),
            ("Top Recommended Tool", top,                                               False),
            ("Pricing Model",        comp.get("Pricing Model",     {}).get(top, "—"),  False),
            ("Est. Monthly Cost",    comp.get("Est. Cost/Mo",      {}).get(top, "—"),  False),
            ("Source Connectors",    comp.get("Source Connectors", {}).get(top, "—"),  True),
            ("Deployment",           comp.get("Deployment",        {}).get(top, "—"),  False),
            ("Compliance",           comp.get("Compliance",        {}).get(top, "—"),  False),
            ("Setup Complexity",     comp.get("Setup Complexity",  {}).get(top, "—"),  False),
            ("Why It Fits",          comp.get("Why It Fits",       {}).get(top, "—"),  False),
        ]
        for key, val, hl in entries:
            pdf.kv_row(key, val, highlight=hl)
    else:
        pdf.body_text("Run the Tool Comparison to populate this section.", font_size=9)
    pdf.ln(4)

    # Section 3 – Conversation
    # pdf.section_title("3. Conversation Summary")
    # for msg in messages:
    #     role = "You" if msg["role"] == "user" else "IDSA"
    #     pdf.set_x(PDF_L_MARGIN)
    #     pdf.set_font("Helvetica", "B", 9)
    #     pdf.cell(PDF_USABLE_W, 5, f"[{role}]", ln=True)
    #     pdf.body_text(msg.get("content", ""), font_size=9)
    #     pdf.ln(1)

    # Section 4 – Full Strategy Text
    # if report_text:
    #     pdf.add_page()
    #     pdf.section_title("4. Full Strategy & Recommendations")
    #     clean = (report_text.replace("**", "").replace("## ", "")
    #              .replace("### ", "").replace("# ", ""))
    #     pdf.body_text(clean, font_size=10)

    # Section 5 – Tool Comparison table (incl. Source Connectors)
    if comparison_data:
        pdf.add_page()
        pdf.section_title("5. Tool Comparison Report (incl. Source Connectors)")
        tools      = comparison_data.get("tools", [])
        comp       = comparison_data.get("comparison", {})
        dim_col_w  = 58
        tool_col_w = (PDF_USABLE_W - dim_col_w) / max(len(tools), 1)
        col_ws     = [dim_col_w] + [tool_col_w] * len(tools)

        # Header
        pdf.set_fill_color(*IDSAReportPDF.BRAND_PRIMARY)
        pdf.set_text_color(255, 255, 255)
        pdf.set_font("Helvetica", "B", 8)
        pdf.set_x(PDF_L_MARGIN)
        pdf.cell(col_ws[0], 7, "Dimension", border=1, fill=True)
        for t, cw in zip(tools, col_ws[1:]):
            pdf.cell(cw, 7, _safe(t), border=1, fill=True)
        pdf.ln()
        pdf.set_text_color(*IDSAReportPDF.BRAND_DARK)

        fill = False
        for dim in COMPARISON_DIMENSIONS:
            row_data   = comp.get(dim, {})
            is_src_con = (dim == "Source Connectors")

            if is_src_con:
                pdf.set_fill_color(187, 222, 251)
            elif fill:
                pdf.set_fill_color(235, 242, 255)
            else:
                pdf.set_fill_color(255, 255, 255)

            max_lines = 1
            for t in tools:
                val  = _safe(str(row_data.get(t, "-")))
                cpl  = max(1, int(tool_col_w / 1.8))
                max_lines = max(max_lines, max(1, len(val) // cpl + 1))
            row_h = max(6, min(max_lines * 5, 20))

            pdf.set_x(PDF_L_MARGIN)
            pdf.set_font("Helvetica", "B", 7.5)
            pdf.cell(col_ws[0], row_h, _safe(dim), border=1, fill=True)
            pdf.set_font("Helvetica", size=7.5)
            for t, cw in zip(tools, col_ws[1:]):
                val = _safe(str(row_data.get(t, "-")))
                if dim == "Why It Fits":
                    xs, ys = pdf.get_x(), pdf.get_y()
                    pdf.multi_cell(cw, 5, val, border=1, fill=True)
                    pdf.set_xy(xs + cw, ys)
                else:
                    pdf.cell(cw, row_h, val[:70], border=1, fill=True)
            pdf.ln()
            fill = not fill
        pdf.ln(4)

    # Section 6 – Pricing Reference
    pdf.add_page()
    pdf.section_title("6. ETL Tool Pricing Reference")
    pricing_data = [
        ("Fivetran",           "MAR-based",          "$1-$2 / 1K MAR",  "Managed, no-code"),
        ("Airbyte OSS",        "Self-hosted, free",  "$0 (infra only)", "Open source"),
        ("Airbyte Cloud",      "Credit-based",       "~$10 / credit",   "Managed cloud"),
        ("AWS Glue",           "DPU-hours",          "$0.44 / DPU-hr",  "Serverless"),
        ("Azure Data Factory", "Pipeline runs",      "$1 / 1K runs",    "Azure-native"),
        ("dbt Cloud",          "Developer seats",    "$50 / seat / mo", "Transforms only"),
        ("Informatica IICS",   "IPU credits",        "Custom pricing",  "Enterprise"),
        ("Stitch",             "Rows replicated",    "From $100 / mo",  "Fast setup"),
        ("Matillion",          "Instance + runtime", "From $2 / hr",    "Cloud-native"),
        ("Snowpipe",           "Credits + storage",  "~$2.50 / credit", "Native Snowflake"),
    ]
    col_w = [38, 42, 38, 72]
    pdf.set_font("Helvetica", "B", 8)
    pdf.set_fill_color(*IDSAReportPDF.BRAND_ACCENT)
    pdf.set_text_color(255, 255, 255)
    pdf.set_x(PDF_L_MARGIN)
    for h, w in zip(["Tool", "Pricing Model", "Approx. Cost", "Best For"], col_w):
        pdf.cell(w, 6, h, border=1, fill=True)
    pdf.ln()
    pdf.set_text_color(*IDSAReportPDF.BRAND_DARK)
    pdf.set_font("Helvetica", size=8)
    fill = False
    for row_vals in pricing_data:
        pdf.set_fill_color(235, 242, 255) if fill else pdf.set_fill_color(255, 255, 255)
        pdf.set_x(PDF_L_MARGIN)
        for val, w in zip(row_vals, col_w):
            pdf.cell(w, 5, _safe(str(val)), border=1, fill=True)
        pdf.ln()
        fill = not fill
    pdf.ln(4)

    # Section 7 – Reference Architecture
    # pdf.section_title("7. Reference Architecture (Source -> Snowflake)")
    # arch = (
    #     "Recommended data flow:\n\n"
    #     "  [Sources] -> [Ingestion] -> [Raw Zone] -> [Transform] -> [Serving Layer]\n\n"
    #     "1. SOURCE SYSTEMS: CRM, databases, files, APIs, web logs\n"
    #     "2. INGESTION: Fivetran / Airbyte / AWS Glue / Snowpipe\n"
    #     "3. RAW ZONE: Immutable append-only Snowflake landing tables\n"
    #     "4. TRANSFORM (dbt): Staging -> Intermediate -> Mart models\n"
    #     "5. SERVING: Tableau, Power BI, Looker, Snowflake Cortex AI\n\n"
    #     "COST TIPS:\n"
    #     "* AUTO_SUSPEND = 60s for dev warehouses\n"
    #     "* COPY INTO for batch loads > 100 MB (cheaper than Snowpipe)\n"
    #     "* Partition large tables by DATE for micro-partition pruning\n"
    #     "* Use Resource Monitors to cap credit spend"
    # )
    # pdf.body_text(arch, font_size=9)
    return bytes(pdf.output())


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 10: UI — SIDEBAR
# ══════════════════════════════════════════════════════════════════════════════

def render_sidebar() -> dict:
    with st.sidebar:
        st.image(
            "https://upload.wikimedia.org/wikipedia/commons/f/ff/Snowflake_Logo.svg",
            width=140,
        )
        st.markdown("### ⚙️ Configure Your Environment")

        sources = st.multiselect(
            "📦 Data Sources", options=DATA_SOURCE_OPTIONS,
            default=st.session_state.user_config.get("sources", []),
        )

        vol_opts  = ["< 1 GB", "1 - 10 GB", "10 - 100 GB", "100 GB - 1 TB", "> 1 TB"]
        saved_vol = st.session_state.user_config.get("data_volume", "1 - 10 GB")
        data_volume = st.selectbox(
            "📊 Data Volume / Day", vol_opts,
            index=vol_opts.index(saved_vol) if saved_vol in vol_opts else 1,
        )

        latency = st.selectbox(
            "⏱️ Latency Requirement",
            ["Batch (daily)", "Near-real-time (hourly)", "Real-time (< 5 min)", "Streaming (< 30s)"],
        )

        budget = st.selectbox(
            "💰 Budget Tier",
            ["Startup (< $500/mo)", "SMB ($500-$2K/mo)", "Mid-market ($2K-$10K/mo)", "Enterprise ($10K+/mo)"],
        )

        preferred_tools = st.multiselect(
            "🔧 Preferred Tools (optional)", options=ETL_TOOLS,
            default=st.session_state.user_config.get("preferred_tools", []),
        )

        notes = st.text_area(
            "📝 Special Requirements",
            value=st.session_state.user_config.get("notes", ""),
            placeholder="HIPAA compliance, on-prem sources...", height=80,
        )

        st.divider()
        st.markdown("### 🤖 LLM Settings")
        gemini_key = st.text_input(
            "Google Gemini API Key", type="password",
            value=st.session_state.gemini_key,
        )
        use_gemini = bool(gemini_key)
        st.caption("✅ Gemini 1.5 Pro active" if use_gemini else "⚡ Using Cortex mistral-large")
        st.session_state.gemini_key = gemini_key
        st.session_state.use_gemini = use_gemini

        # ── Refresh Data ──────────────────────────────────────────────────
        st.divider()
        st.markdown("### 🔄 Knowledge Base")
        
        # Health check for scraper
        if SCRAPER_WEBHOOK_URL:
            scraper_online = check_scraper_health()
            status_icon = "🟢" if scraper_online else "🔴"
            status_text = "Scraper online" if scraper_online else "Scraper offline"
            st.caption(f"{status_icon} {status_text}")
        else:
            st.caption("⚠️ SCRAPER_WEBHOOK_URL not configured")
        
        st.caption(
            f"**{len(SCRAPE_TARGETS)} sources** tracked · "
            "Refresh re-scrapes all vendor docs and reloads Snowflake."
        )
        
        button_disabled = not SCRAPER_WEBHOOK_URL
        if st.button(
            "🔄 Refresh Data", 
            use_container_width=True, 
            type="primary",
            disabled=button_disabled,
            help="Re-scrapes all ETL vendor docs via local scraper webhook." if not button_disabled else "SCRAPER_WEBHOOK_URL not configured",
        ):
            progress_ph = st.empty()
            with st.spinner("Refreshing knowledge base — this may take 2–3 minutes…"):
                log_str = refresh_knowledge_base(progress_ph)
            progress_ph.empty()
            st.session_state.refresh_status = log_str
            st.rerun()

        if st.session_state.refresh_status:
            with st.expander("📋 Last Refresh Log", expanded=False):
                st.markdown(st.session_state.refresh_status)

        st.divider()
        if st.button("🗑️ Clear Conversation", use_container_width=True):
            st.session_state.messages    = []
            st.session_state.last_report = ""
            st.rerun()

        config = {
            "sources":         sources,
            "data_volume":     data_volume,
            "latency":         latency,
            "budget":          budget,
            "preferred_tools": preferred_tools,
            "notes":           notes,
        }
        st.session_state.user_config = config
        return config


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 11: UI — METRICS ROW
# ══════════════════════════════════════════════════════════════════════════════

def render_metrics():
    try:
        session = get_snowpark_session()
        result  = session.sql(
            f"SELECT COUNT(*) AS CNT, COUNT(DISTINCT SOURCE_SITE) AS SITES FROM {KB_TABLE}"
        ).collect()
        cnt, sites = result[0]["CNT"], result[0]["SITES"]
    except Exception:
        cnt, sites = "–", "–"

    c1, c2, c3 = st.columns(3)
    c1.metric("📚 Knowledge Chunks",     cnt)
    c2.metric("🌐 Data Sources Indexed", sites)
    c3.metric("🤖 LLM Engine",
              "Gemini 1.5 Pro" if st.session_state.use_gemini else "Cortex mistral-large")


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 12: UI — TAB 1: CHAT
# ══════════════════════════════════════════════════════════════════════════════

def render_chat_tab(config: dict):
    if not st.session_state.messages:
        st.markdown("**💡 Try asking:**")
        starters = [
            ("🔗 Salesforce → Snowflake", "How do I move Salesforce CRM data to Snowflake? Compare Fivetran vs Airbyte."),
            ("🌐 Web Logs Pipeline",       "Design a pipeline to collect website click logs into Snowflake in near-real-time."),
            ("💸 Cost Comparison",         "Compare pricing for Fivetran, Airbyte OSS and AWS Glue for a 10 GB/day workload."),
        ]
        for col, (label, query) in zip(st.columns(3), starters):
            with col:
                if st.button(label, use_container_width=True):
                    st.session_state.messages.append({"role": "user", "content": query})
                    st.rerun()

    for msg in st.session_state.messages:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"])

    if prompt := st.chat_input("Ask about ETL tools, pipelines, architecture, pricing…"):
        st.session_state.messages.append({"role": "user", "content": prompt})
        with st.chat_message("user"):
            st.markdown(prompt)
        with st.chat_message("assistant"):
            with st.spinner("🔍 Searching knowledge base & generating insights…"):
                response = generate_response(prompt, config)
            st.markdown(response)
            st.session_state.messages.append({"role": "assistant", "content": response})
            st.session_state.last_report = response
            save_session(st.session_state.session_id, config,
                         st.session_state.messages, response)


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 13: UI — TAB 2: TOOL COMPARISON
# ══════════════════════════════════════════════════════════════════════════════

def render_comparison_tab(config: dict):
    st.markdown(
        "Generate a **live, personalised tool comparison** based on your configured "
        "data sources, volume, latency, and budget.  "
        "The **Source Connectors** row lists each tool's relevant connectors."
    )

    col_gen, col_regen = st.columns([2, 1])
    with col_gen:
        generate_btn = st.button("⚡ Generate Tool Comparison", type="primary",
                                 use_container_width=True)
    with col_regen:
        regen_btn = st.button("🔁 Regenerate", use_container_width=True,
                              help="Force a new LLM call even if a cached result exists")

    if regen_btn:
        st.session_state.comparison_data = None

    if generate_btn or (regen_btn and not st.session_state.comparison_data):
        if not config.get("sources"):
            st.warning("⚠️  Please select at least one **Data Source** in the sidebar first.")
            return
        with st.spinner("🤖 Analysing your profile and generating comparison…"):
            data = generate_tool_comparison(
                sources=config.get("sources", []),
                volume=config.get("data_volume", ""),
                latency=config.get("latency", ""),
                budget=config.get("budget", ""),
            )
        if data:
            st.session_state.comparison_data = data
        else:
            st.error("❌ The LLM did not return valid JSON. Try **Regenerate** or check LLM settings.")
            return

    if st.session_state.comparison_data:
        data  = st.session_state.comparison_data
        tools = data.get("tools", [])
        comp  = data.get("comparison", {})

        st.markdown(TABLE_CSS, unsafe_allow_html=True)
        st.markdown(render_comparison_table(data), unsafe_allow_html=True)

        with st.expander("🔍 Raw JSON data", expanded=False):
            st.json(data)

        st.markdown("---")
        st.markdown("#### 💡 Quick Insights")
        insight_cols = st.columns(len(tools))
        for col, tool in zip(insight_cols, tools):
            with col:
                st.markdown(f"**{tool}**")
                st.metric("Est. Cost/Mo",     comp.get("Est. Cost/Mo",     {}).get(tool, "—"))
                st.metric("Setup Complexity", comp.get("Setup Complexity", {}).get(tool, "—"))
                st.metric("Latency",          comp.get("Latency",          {}).get(tool, "—"))
                src_conn = comp.get("Source Connectors", {}).get(tool, "")
                if src_conn:
                    st.caption(f"🔌 **Connectors:** {src_conn[:180]}{'…' if len(src_conn) > 180 else ''}")
                why = comp.get("Why It Fits", {}).get(tool, "")
                if why:
                    st.caption(why[:200] + ("…" if len(why) > 200 else ""))
    else:
        st.info("👆 Click **Generate Tool Comparison** to create your personalised comparison table.")


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 14: UI — TAB 3: REPORT & DOWNLOAD
# ══════════════════════════════════════════════════════════════════════════════

def render_report_tab(config: dict):
    st.markdown(
        "The structured **Final Report** table below summarises your configuration "
        "and the top recommended tool — including the **Source Connectors** column."
    )

    # ── Structured Final Report table ─────────────────────────────────────────
    st.markdown("#### 📋 Final Report Summary")
    st.markdown(TABLE_CSS, unsafe_allow_html=True)
    st.markdown(
        render_final_report_table(config, st.session_state.comparison_data),
        unsafe_allow_html=True,
    )

    if not st.session_state.comparison_data:
        st.info(
            "💡 Go to **Tool Comparison** tab and click Generate to populate the "
            "recommendation rows (including Source Connectors) above."
        )

    st.markdown("---")

    # ── Full comparison table preview ─────────────────────────────────────────
    if st.session_state.comparison_data:
        with st.expander("📊 View Full Tool Comparison Table", expanded=False):
            st.markdown(TABLE_CSS, unsafe_allow_html=True)
            st.markdown(render_comparison_table(st.session_state.comparison_data),
                        unsafe_allow_html=True)

    # ── Chat preview ──────────────────────────────────────────────────────────
    if st.session_state.last_report:
        with st.expander("💬 Latest Chat Recommendation (preview)", expanded=False):
            st.markdown(st.session_state.last_report[:800] + "…")

    st.markdown("---")

    # ── PDF export ────────────────────────────────────────────────────────────
    col_info, col_btn = st.columns([2, 1])
    with col_info:
        items = []
        if st.session_state.messages:
            items.append(f"✅ {len(st.session_state.messages)} chat messages")
        if st.session_state.last_report:
            items.append("✅ Latest IDSA recommendation")
        if st.session_state.comparison_data:
            items.append("✅ Tool comparison + Source Connectors")
        if items:
            for item in items:
                st.success(item)
        else:
            st.info("Use the Chat or Comparison tabs to generate content first.")

    with col_btn:
        if st.session_state.messages or st.session_state.comparison_data:
            if st.button("📥 Build PDF Report", type="primary", use_container_width=True):
                with st.spinner("Building PDF…"):
                    pdf_bytes = build_pdf(
                        config=config,
                        messages=st.session_state.messages,
                        report_text=st.session_state.last_report,
                        comparison_data=st.session_state.comparison_data,
                    )
                st.download_button(
                    label="⬇️ Download PDF",
                    data=pdf_bytes,
                    file_name=f"IDSA_Report_{datetime.now():%Y%m%d_%H%M}.pdf",
                    mime="application/pdf",
                    use_container_width=True,
                )


# ══════════════════════════════════════════════════════════════════════════════
# ── SECTION 15: ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

def main():
    st.set_page_config(
        page_title=APP_TITLE, page_icon="🧠",
        layout="wide", initial_sidebar_state="expanded",
    )

    st.markdown("""
    <style>
    [data-testid="stChatMessage"] { border-radius:10px; padding:6px 0; }
    [data-testid="stSidebar"]     { background:#f0f4ff; }
    .stButton > button            { border-radius:8px; font-weight:600; }
    .stTabs [data-baseweb="tab"]  { font-size:0.95rem; font-weight:600; }
    </style>
    """, unsafe_allow_html=True)

    init_session()
    config = render_sidebar()

    st.markdown("""
    <div style="background:linear-gradient(135deg,#0d47a1 0%,#1565c0 60%,#1976d2 100%);
    padding:28px 32px;border-radius:12px;margin-bottom:20px;
    box-shadow:0 4px 20px rgba(13,71,161,0.35);">
      <h1 style="color:#fff;margin:0;font-size:2rem;font-weight:800;">
        🧠 Intelligent Data Strategy Advisor
      </h1>
      <p style="color:#bbdefb;margin:8px 0 0;font-size:1rem;">
        Snowflake Cortex Search &nbsp;·&nbsp; Gemini 1.5 Pro &nbsp;·&nbsp; Real-time ETL Intelligence
      </p>
    </div>
    """, unsafe_allow_html=True)

    render_metrics()
    st.divider()

    tab_chat, tab_compare, tab_report = st.tabs([
        "💬 Chat Assistant",
        "📊 Tool Comparison",
        "📄 Report & Download",
    ])
    with tab_chat:
        render_chat_tab(config)
    with tab_compare:
        render_comparison_tab(config)
    with tab_report:
        render_report_tab(config)


if __name__ == "__main__":
    main()