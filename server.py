"""
USPTO ODP Patent-Filings MCP Connector (SRC-PATENTSVIEW — Path 2 / interim)
===========================================================================

Built for the migration window: PatentsView's PatentSearch API
(search.patentsview.org) is interrupted by the ODP migration and its key system
is NOT compatible with ODP keys. This connector instead runs on the USPTO Open
Data Portal Patent File Wrapper search API (api.uspto.gov), which works TODAY
with the same ODP key your USPTO connector already uses.

It serves the part of SRC-PATENTSVIEW that ODP can support right now —
"where is innovation accelerating" (IP-velocity, S4/S10) — measured on patent
APPLICATION filings, which actually LEAD grants by ~18 months (a better forward
signal than grant counts).

HONEST SCOPE (vs. the full PatentsView source):
  * Velocity: YES — application-filing counts per year by topic.
  * Ownership: PARTIAL — raw top-filer names only. ODP does NOT provide
    PatentsView's DISAMBIGUATED assignee graph, so names are not merged
    ("IBM Corp" and "International Business Machines" may appear separately).
    Treat top_filers as indicative, not a clean concentration/HHI.
  * Citations: NO — ODP exposes no forward-citation graph. (PatentsView's
    citation tools return once USPTO reintroduces that function on ODP.)

Tools:
  * filing_velocity -> applications filed per year for a topic + acceleration read
  * top_filers      -> raw (non-disambiguated) top applicant names for a topic
  * recent_filings  -> recent matching applications (title, no., date, applicant)

Data access: FREE, ODP REST API, PIT_FULL. Set USPTO_ODP_API_KEY (or USPTO_API_KEY
— the same key value your USPTO connector uses). ODP covers filings from 2001-01-01.

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import date
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

BASE = os.environ.get("ODP_BASE", "https://api.uspto.gov/api/v1").rstrip("/")
SEARCH_URL = f"{BASE}/patent/applications/search"
API_KEY = (os.environ.get("USPTO_ODP_API_KEY")
           or os.environ.get("USPTO_API_KEY") or "").strip()
MAX_RPS = float(os.environ.get("ODP_MAX_RPS", "2"))
# Facet field used by top_filers; ODP field naming may vary, so it's overridable
# and the tool degrades gracefully if facets aren't returned.
APPLICANT_FACET = os.environ.get("ODP_APPLICANT_FACET", "firstApplicantName")

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("uspto-odp-filings", transport_security=_security)


# ----------------------------------------------------------------------------
# HTTP layer
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


class _NeedKey(Exception):
    pass


async def _search(payload: dict) -> dict:
    if not API_KEY:
        raise _NeedKey("No ODP API key. Set USPTO_ODP_API_KEY (or reuse "
                       "USPTO_API_KEY) — the key from data.uspto.gov.")
    await _limiter.wait()
    async with httpx.AsyncClient(timeout=50.0, follow_redirects=True) as c:
        r = await c.post(SEARCH_URL, json=payload,
                         headers={"X-API-KEY": API_KEY,
                                  "Content-Type": "application/json",
                                  "Accept": "application/json"})
    if r.status_code in (401, 403):
        raise _NeedKey(f"ODP returned {r.status_code} — check the ODP API key "
                       "(note: a PatentSearch key will NOT work here; this needs "
                       "an ODP key from data.uspto.gov).")
    if r.status_code == 429:
        raise RuntimeError("ODP rate limit hit; slow down and retry.")
    txt = (r.text or "").strip()
    if r.status_code >= 400:
        raise RuntimeError(f"ODP {r.status_code}: {txt[:300] or '(empty)'}")
    if not txt:
        return {}
    try:
        body = r.json()
    except Exception:
        raise RuntimeError(f"ODP non-JSON: {txt[:200]}")
    return body if isinstance(body, dict) else {}


def _pick(d: dict, *keys: str) -> Any:
    if not isinstance(d, dict):
        return None
    low = {k.lower(): v for k, v in d.items()}
    for k in keys:
        v = low.get(k.lower())
        if v not in (None, ""):
            return v
    return None


def _count(body: dict) -> int:
    for k in ("count", "totalResults", "recordTotalQuantity", "totalCount"):
        v = body.get(k)
        if isinstance(v, int):
            return v
    bag = body.get("patentFileWrapperDataBag")
    return len(bag) if isinstance(bag, list) else 0


def _topic_q(query: str) -> str:
    q = query.strip().replace('"', "")
    return f'inventionTitle:"{q}"' if " " in q else f"inventionTitle:{q}"


def _year_filter(year: int) -> dict:
    return {"field": "filingDate", "valueFrom": f"{year}-01-01",
            "valueTo": f"{year}-12-31"}


def _base_payload(query: str, utility_only: bool) -> dict:
    p: dict[str, Any] = {"q": _topic_q(query)}
    if utility_only:
        p["filters"] = [{"name": "applicationTypeLabelName", "value": ["Utility"]}]
    return p


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def filing_velocity(query: str, years: int = 6,
                          utility_only: bool = True) -> dict:
    """Patent APPLICATIONS filed per year for a topic — is innovation accelerating?

    Filings lead grants by ~18 months, so this is a forward IP-velocity signal
    (S4/S10). Topic is matched in the invention title.

    Args:
        query: Topic, e.g. "solid state battery". Multi-word = exact phrase.
        years: Recent years to cover (default 6). ODP data starts 2001.
        utility_only: Limit to utility applications (default True).
    Returns:
        Filings per year and an acceleration read.
    """
    this_year = date.today().year
    yrs = [y for y in range(this_year - max(2, min(years, 24)) + 1, this_year + 1)
           if y >= 2001]
    series = []
    for y in yrs:
        payload = _base_payload(query, utility_only)
        payload["rangeFilters"] = [_year_filter(y)]
        payload["pagination"] = {"offset": 0, "limit": 1}
        try:
            body = await _search(payload)
        except _NeedKey as e:
            return {"query": query, "found": False, "note": str(e)}
        except RuntimeError as e:
            return {"query": query, "found": False, "note": str(e)}
        series.append({"year": y, "filings": _count(body)})
    if not any(s["filings"] for s in series):
        return {"query": query, "found": False,
                "note": "No filings matched in the title. Try a broader/standard "
                        "phrase; ODP searches application titles and covers 2001+."}
    early = series[max(0, len(series) - 4)]["filings"] or 1
    recent = series[-2]["filings"] if len(series) >= 2 else series[-1]["filings"]
    growth = round((recent / early - 1) * 100, 1) if early else None
    read = ("ACCELERATING strongly" if (growth or 0) >= 50 else
            "accelerating" if (growth or 0) >= 15 else
            "declining" if (growth or 0) <= -15 else "flat")
    return {
        "query": query, "utility_only": utility_only, "found": True,
        "by_year": series,
        "acceleration_pct_3yr": growth, "velocity_read": read,
        "note": "Counts are APPLICATION filings (lead grants ~18 mo). The most "
                "recent 1-2 years are still publishing, so they understate. "
                "Accelerating filings = the velocity half of S4/S10.",
        "scope_note": "ODP filing data; no disambiguated assignee or citation "
                      "graph (see top_filers caveat).",
    }


@mcp.tool()
async def top_filers(query: str, since_year: int | None = None,
                     top_n: int = 15, utility_only: bool = True) -> dict:
    """Raw top applicant names for a topic (NOT disambiguated).

    Indicative "who's filing" only. ODP does not merge assignee variants, so the
    same owner can appear under several names — do not read this as a clean
    ownership HHI (that needs PatentsView, which returns post-migration).

    Args:
        query: Topic (invention title); multi-word = exact phrase.
        since_year: Only filings from this year onward (default last 5 years).
        top_n: How many applicant names to list (default 15).
        utility_only: Limit to utility applications (default True).
    Returns:
        Raw applicant names with filing counts (clearly marked non-disambiguated).
    """
    yr = max(2001, since_year or (date.today().year - 5))
    payload = _base_payload(query, utility_only)
    payload["rangeFilters"] = [{"field": "filingDate", "valueFrom": f"{yr}-01-01",
                                "valueTo": f"{date.today().year}-12-31"}]
    payload["facets"] = [APPLICANT_FACET]
    payload["pagination"] = {"offset": 0, "limit": 1}
    try:
        body = await _search(payload)
    except _NeedKey as e:
        return {"query": query, "found": False, "note": str(e)}
    except RuntimeError as e:
        return {"query": query, "found": False, "note": str(e)}
    total = _count(body)
    # Facets may come back under a few shapes; parse defensively.
    facets = body.get("facets") or body.get("aggregations") or {}
    buckets = None
    if isinstance(facets, dict):
        node = facets.get(APPLICANT_FACET) or facets.get(APPLICANT_FACET.lower())
        if isinstance(node, dict):
            buckets = node.get("buckets") or node.get("values") or node
        elif isinstance(node, list):
            buckets = node
    out = []
    if isinstance(buckets, dict):
        out = [{"applicant": k, "filings": v} for k, v in buckets.items()]
    elif isinstance(buckets, list):
        for b in buckets:
            if isinstance(b, dict):
                out.append({"applicant": _pick(b, "key", "value", "name", "label"),
                            "filings": _pick(b, "count", "docCount", "doc_count", "quantity")})
    out = [o for o in out if o.get("applicant")]
    out.sort(key=lambda x: (x.get("filings") or 0), reverse=True)
    if not out:
        return {"query": query, "found": False,
                "total_matching_filings": total,
                "note": "Facet breakdown unavailable from ODP for this field. "
                        "Set ODP_APPLICANT_FACET to the correct facet field name, "
                        "or use recent_filings to see applicants directly.",
                "facet_field_tried": APPLICANT_FACET}
    return {
        "query": query, "since_year": yr, "found": True,
        "total_matching_filings": total,
        "top_filers_raw": out[:top_n],
        "warning": "RAW applicant names — NOT disambiguated. The same owner may "
                   "appear under multiple names; this is indicative, not an HHI. "
                   "Disambiguated ownership returns with PatentsView post-migration.",
    }


@mcp.tool()
async def recent_filings(query: str, since_year: int | None = None,
                         limit: int = 25, utility_only: bool = True) -> dict:
    """Recent patent applications matching a topic (drill-down list).

    Args:
        query: Topic (invention title); multi-word = exact phrase.
        since_year: Only filings from this year onward (default last 3 years).
        limit: Max applications to return (default 25, max 100).
        utility_only: Limit to utility applications (default True).
    Returns:
        Applications with title, application number, filing date, and applicant.
    """
    yr = max(2001, since_year or (date.today().year - 3))
    payload = _base_payload(query, utility_only)
    payload["rangeFilters"] = [{"field": "filingDate", "valueFrom": f"{yr}-01-01",
                                "valueTo": f"{date.today().year}-12-31"}]
    payload["sort"] = [{"field": "filingDate", "order": "Desc"}]
    payload["pagination"] = {"offset": 0, "limit": max(1, min(limit, 100))}
    try:
        body = await _search(payload)
    except _NeedKey as e:
        return {"query": query, "found": False, "note": str(e)}
    except RuntimeError as e:
        return {"query": query, "found": False, "note": str(e)}
    bag = body.get("patentFileWrapperDataBag") or body.get("results") or []
    out = []
    for w in bag:
        meta = w.get("applicationMetaData", w) if isinstance(w, dict) else {}
        out.append({
            "application_number": _pick(w, "applicationNumberText") or _pick(meta, "applicationNumberText"),
            "title": _pick(meta, "inventionTitle"),
            "filing_date": _pick(meta, "filingDate"),
            "applicant": _pick(meta, "firstApplicantName", "firstInventorName"),
            "status": _pick(meta, "applicationStatusDescriptionText"),
        })
    if not out:
        return {"query": query, "found": False,
                "total_matching_filings": _count(body),
                "note": "No applications returned (try a broader topic/year)."}
    return {"query": query, "since_year": yr, "found": True,
            "total_matching_filings": _count(body),
            "returned": len(out), "filings": out}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[uspto-odp-filings] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"api_key={'set' if API_KEY else 'MISSING'} | base={BASE} | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
