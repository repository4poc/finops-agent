from __future__ import annotations

import asyncio
import logging
import os
import random
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Optional

from dotenv import load_dotenv
from azure.identity import DefaultAzureCredential
from azure.mgmt.advisor import AdvisorManagementClient
from azure.mgmt.costmanagement import CostManagementClient
from azure.mgmt.costmanagement.models import (
    QueryAggregation,
    QueryDataset,
    QueryDefinition,
    QueryGrouping,
    QueryTimePeriod,
)
from mcp.server.fastmcp import FastMCP

# <repo>/src/finops_agent/mcps/server.py -> parents[3] = <repo>
load_dotenv(Path(__file__).resolve().parents[3] / ".env")

# stdout is reserved for the MCP protocol, so log to stderr only
logging.basicConfig(stream=sys.stderr, level=logging.INFO)
logger = logging.getLogger("cost-management-mcp")

mcp = FastMCP("CostManagement")

# --------------------------------------------------
# Configuration
# --------------------------------------------------

SUBSCRIPTION_ID = os.getenv("AZURE_SUBSCRIPTION_ID", "").strip()
if not SUBSCRIPTION_ID:
    raise RuntimeError("AZURE_SUBSCRIPTION_ID environment variable is required.")

DEFAULT_SCOPE = os.getenv("AZURE_DEFAULT_SCOPE", "").strip()
CACHE_TTL = int(os.getenv("AZURE_COST_CACHE_TTL", "300"))

credential = DefaultAzureCredential()
# retry_total=0: our own loop handles 429s; SDK retries would burn extra quota
cost_client = CostManagementClient(credential, retry_total=0)
advisor_client = AdvisorManagementClient(credential, SUBSCRIPTION_ID)

# One Cost Management query at a time, plus a short-lived result cache
_cost_lock = threading.Lock()
_cache: dict = {}

_RETRY_HEADERS = (
    "x-ms-ratelimit-microsoft.costmanagement-entity-retry-after",
    "x-ms-ratelimit-microsoft.costmanagement-tenant-retry-after",
    "x-ms-ratelimit-microsoft.costmanagement-client-retry-after",
    "x-ms-ratelimit-microsoft.costmanagement-qpu-retry-after",
    "Retry-After",
)


# --------------------------------------------------
# Helpers
# --------------------------------------------------

def resolve_scope(scope: Optional[str]) -> str:
    # Argument, then default scope, then subscription
    if scope and scope.strip():
        return scope.strip().rstrip("/")
    if DEFAULT_SCOPE:
        return DEFAULT_SCOPE.rstrip("/")
    return f"/subscriptions/{SUBSCRIPTION_ID}"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def clamp(value: int, low: int, high: int) -> int:
    return max(low, min(int(value), high))


def to_decimal(value: Any) -> Decimal:
    try:
        return Decimal(str(value).strip().strip('"'))
    except (InvalidOperation, ValueError):
        return Decimal("0")


def clean(value: Any, default: str = "Unknown") -> str:
    if value is None:
        return default
    text = str(value).strip().strip('"')
    return text or default


def row_cost(row: dict) -> Decimal:
    for key in ("PreTaxCost", "Cost", "CostUSD"):
        if key in row:
            return to_decimal(row[key])
    return Decimal("0")


def _enum_text(value: Any) -> str:
    """Plain value of an SDK enum (or string), e.g. 'Cost'."""
    return str(getattr(value, "value", value) or "")


def _retry_after(exc: Exception) -> Optional[float]:
    headers = getattr(getattr(exc, "response", None), "headers", None) or {}
    for name in _RETRY_HEADERS:
        value = headers.get(name)
        if value:
            try:
                return max(1.0, float(value))
            except ValueError:
                pass
    return None


def run_query(
    scope: str,
    start: datetime,
    end: datetime,
    granularity: Optional[str] = None,
    group_by: Optional[str] = None,
    ttl: Optional[int] = None,
) -> list[dict]:
    """Cached, serialized, retrying Cost Management query. Rows keyed by column name."""
    # Round to the hour so repeated requests produce the same cache key
    rounded_start = start.replace(minute=0, second=0, microsecond=0)
    rounded_end = end.replace(minute=0, second=0, microsecond=0)
    if rounded_end <= rounded_start:
        rounded_end = end
    start, end = rounded_start, rounded_end

    key = (scope, start.isoformat(), end.isoformat(), granularity, group_by)
    hit = _cache.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]

    dataset = QueryDataset(
        granularity=granularity,
        aggregation={
            "totalCost": QueryAggregation(name="PreTaxCost", function="Sum")
        },
    )
    if group_by:
        dataset.grouping = [QueryGrouping(type="Dimension", name=group_by)]

    query = QueryDefinition(
        type="ActualCost",
        timeframe="Custom",
        time_period=QueryTimePeriod(from_property=start, to=end),
        dataset=dataset,
    )

    with _cost_lock:
        # Another thread may have filled the cache while we waited for the lock
        hit = _cache.get(key)
        if hit and hit[0] > time.monotonic():
            return hit[1]

        for attempt in range(5):
            try:
                result = cost_client.query.usage(scope, query)
                break
            except Exception as exc:
                status = getattr(exc, "status_code", None)
                if status != 429 or attempt == 4:
                    raise
                delay = _retry_after(exc) or (2 ** attempt * 5 + random.random())
                delay = min(delay, 120)
                logger.warning(
                    "429 from Cost Management; retry %s/4 in %.0fs",
                    attempt + 1, delay,
                )
                time.sleep(delay)

        names = [column.name for column in (result.columns or [])]
        rows = [dict(zip(names, row)) for row in (result.rows or [])]
        _cache[key] = (time.monotonic() + (ttl or CACHE_TTL), rows)
        return rows


# --------------------------------------------------
# Synchronous implementations (run in worker threads)
# --------------------------------------------------

def _daily_base(scope: Optional[str]) -> list[dict]:
    """One cached 90-day daily query that serves trend and month-to-date."""
    today = utc_now().replace(hour=0, minute=0, second=0, microsecond=0)
    return run_query(
        resolve_scope(scope),
        today - timedelta(days=89),
        today + timedelta(days=1),
        granularity="Daily",
        ttl=1800,  # 30 minutes
    )


def _daily_cost_trend(days: int, scope: Optional[str]) -> list[dict]:
    days = clamp(days, 1, 90)
    today = utc_now().replace(hour=0, minute=0, second=0, microsecond=0)
    cutoff = (today - timedelta(days=days - 1)).strftime("%Y%m%d")

    rows = [
        r for r in _daily_base(scope)
        if str(clean(r.get("UsageDate"), "")) >= cutoff
    ]
    rows.sort(key=lambda r: str(r.get("UsageDate")))
    return [
        {
            "usage_date": clean(r.get("UsageDate"), None),
            "cost": float(round(row_cost(r), 2)),
            "currency": clean(r.get("Currency")),
        }
        for r in rows
    ]


def _current_month_cost(scope: Optional[str]) -> dict:
    first = utc_now().strftime("%Y%m01")
    rows = [
        r for r in _daily_base(scope)
        if str(clean(r.get("UsageDate"), "")) >= first
    ]
    total = sum((row_cost(r) for r in rows), Decimal("0"))
    currency = next((clean(r["Currency"]) for r in rows if "Currency" in r), None)
    return {
        "period": "CurrentMonthToDate",
        "cost": float(round(total, 2)),
        "currency": currency,
    }


def _top_grouped(days: int, top: int, scope: Optional[str],
                 dimension: str, key_name: str) -> list[dict]:
    days, top = clamp(days, 1, 90), clamp(top, 1, 25)
    end = utc_now()
    rows = run_query(resolve_scope(scope), end - timedelta(days=days), end,
                     group_by=dimension)
    items = [
        {
            key_name: clean(r.get(dimension)),
            "cost": float(round(row_cost(r), 2)),
            "currency": clean(r.get("Currency")),
        }
        for r in rows
    ]
    return sorted(items, key=lambda x: x["cost"], reverse=True)[:top]


def _cost_saving_suggestions() -> dict:
    suggestions = []
    total_seen = 0
    categories_seen: dict[str, int] = {}

    for rec in advisor_client.recommendations.list():
        total_seen += 1
        category = _enum_text(rec.category)
        categories_seen[category] = categories_seen.get(category, 0) + 1

        if category.lower() != "cost":
            continue

        desc = rec.short_description
        meta = rec.resource_metadata
        suggestions.append({
            "impact": _enum_text(rec.impact) or None,
            "problem": desc.problem if desc else None,
            "solution": desc.solution if desc else None,
            "resource_id": meta.resource_id if meta else None,
            "recommendation_type_id": (
                str(rec.recommendation_type_id)
                if rec.recommendation_type_id else None
            ),
            "last_updated": (
                rec.last_updated.isoformat() if rec.last_updated else None
            ),
        })
        if len(suggestions) >= 50:
            break

    logger.info(
        "Advisor: %d total recommendations, categories=%s, cost=%d",
        total_seen, categories_seen, len(suggestions),
    )

    return {
        "count": len(suggestions),
        "total_advisor_recommendations": total_seen,
        "categories_found": categories_seen,
        "recommendations": suggestions,
        "note": (
            ""
            if suggestions
            else "The Advisor call succeeded but there are no active Cost "
                 "recommendations for this subscription. This is not an error."
        ),
    }


def _advisor_recommendations(category: Optional[str], limit: int) -> dict:
    wanted = (category or "").replace(" ", "").lower()  # "High Availability" -> "highavailability"
    limit = clamp(limit, 1, 100)

    items = []
    counts: dict[str, int] = {}

    for rec in advisor_client.recommendations.list():
        cat = _enum_text(rec.category)
        counts[cat] = counts.get(cat, 0) + 1

        if wanted and cat.lower() != wanted:
            continue
        if len(items) >= limit:
            continue  # keep counting categories, stop collecting

        desc = rec.short_description
        meta = rec.resource_metadata
        items.append({
            "category": cat,
            "impact": _enum_text(rec.impact) or None,
            "risk": _enum_text(getattr(rec, "risk", None)) or None,
            "problem": desc.problem if desc else None,
            "solution": desc.solution if desc else None,
            "impacted_type": getattr(rec, "impacted_field", None),
            "impacted_resource": getattr(rec, "impacted_value", None),
            "resource_id": meta.resource_id if meta else None,
            "recommendation_type_id": (
                str(rec.recommendation_type_id)
                if rec.recommendation_type_id else None
            ),
            "last_updated": (
                rec.last_updated.isoformat() if rec.last_updated else None
            ),
        })

    return {
        "count": len(items),
        "categories_found": counts,
        "recommendations": items,
    }


# --------------------------------------------------
# MCP tools
# --------------------------------------------------

@mcp.tool()
async def get_current_month_cost(scope: Optional[str] = None) -> dict:
    """Gets current month-to-date Azure cost. Optional scope, e.g.
    /subscriptions/{id} or /subscriptions/{id}/resourceGroups/{name}."""
    return await asyncio.to_thread(_current_month_cost, scope)


@mcp.tool()
async def get_daily_cost_trend(days: int = 30, scope: Optional[str] = None) -> list:
    """Gets Azure daily cost trend for a time range (1-90 days)."""
    return await asyncio.to_thread(_daily_cost_trend, days, scope)


@mcp.tool()
async def get_top_services_by_cost(
    days: int = 30, top: int = 10, scope: Optional[str] = None
) -> list:
    """Gets top Azure services by cost."""
    return await asyncio.to_thread(
        _top_grouped, days, top, scope, "ServiceName", "service_name"
    )


@mcp.tool()
async def get_top_resource_groups_by_cost(
    days: int = 30, top: int = 10, scope: Optional[str] = None
) -> list:
    """Gets top Azure resource groups by cost."""
    return await asyncio.to_thread(
        _top_grouped, days, top, scope, "ResourceGroupName", "resource_group_name"
    )


@mcp.tool()
async def get_cost_saving_suggestions() -> dict:
    """Returns cost-saving suggestions using Azure Advisor cost recommendations."""
    return await asyncio.to_thread(_cost_saving_suggestions)


@mcp.tool()
async def get_advisor_recommendations(
    category: Optional[str] = None, limit: int = 50
) -> dict:
    """Lists Azure Advisor recommendations with full details for ANY category.
    category (optional): Cost, Security, Performance, HighAvailability or
    OperationalExcellence. Omit it to return all categories."""
    return await asyncio.to_thread(_advisor_recommendations, category, limit)


@mcp.tool()
async def get_cost_optimization_summary(
    days: int = 30, scope: Optional[str] = None
) -> dict:
    """Creates a FinOps-style summary from current cost, top services,
    resource groups, and Advisor recommendations."""
    days = clamp(days, 1, 90)

    current_month, services, groups, suggestions = await asyncio.gather(
        asyncio.to_thread(_current_month_cost, scope),
        asyncio.to_thread(_top_grouped, days, 5, scope, "ServiceName", "service_name"),
        asyncio.to_thread(_top_grouped, days, 5, scope, "ResourceGroupName", "resource_group_name"),
        asyncio.to_thread(_cost_saving_suggestions),
    )

    return {
        "current_month_cost": current_month,
        "top_services": services,
        "top_resource_groups": groups,
        "savings_suggestions": suggestions["recommendations"][:10],
        "advisor_note": suggestions["note"],
        "notes": [
            "Validate Azure Advisor recommendations before applying changes.",
            "Prioritize high-impact recommendations for idle, underutilized, or oversized resources.",
            "Review top services and resource groups with sudden cost growth.",
        ],
    }


if __name__ == "__main__":
    mcp.run(transport="stdio")