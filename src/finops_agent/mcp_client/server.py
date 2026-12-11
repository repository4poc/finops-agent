"""
Azure FinOps MCP Server - optimized edition.

Key improvements:
- Cost queries are cached by scope, date range, granularity and grouping.
- Long date ranges are split into <=90-day Azure Cost Management requests.
- Cost Management calls are concurrency-limited and retry 429/5xx responses.
- Reports reuse one shared cost-data bundle instead of refetching daily data.
- Advisor, budget and Resource Graph results have short TTL caches.
- All cost totals preserve currency separation.
- Existing MCP tool names and their primary arguments are retained.

Configuration:
  AZURE_SUBSCRIPTION_ID       Required subscription ID.
  AZURE_DEFAULT_SCOPE         Optional default Cost Management scope.
  AZURE_COST_QUERY_CONCURRENCY  Default 2.
  AZURE_COST_CACHE_TTL         Default 300 seconds.
  AZURE_ADVISOR_CACHE_TTL      Default 900 seconds.
  AZURE_BUDGET_CACHE_TTL       Default 600 seconds.
  AZURE_RESOURCE_CACHE_TTL     Default 1800 seconds.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import secrets
import statistics
import string
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
from typing import Any, Optional

from azure.core.exceptions import HttpResponseError
from azure.identity import DefaultAzureCredential
from azure.mgmt.advisor import AdvisorManagementClient
from azure.mgmt.consumption import ConsumptionManagementClient
from azure.mgmt.costmanagement import CostManagementClient
from azure.mgmt.costmanagement.models import (
    QueryAggregation,
    QueryDataset,
    QueryDefinition,
    QueryGrouping,
    QueryTimePeriod,
)
from azure.mgmt.resourcegraph import ResourceGraphClient
from azure.mgmt.resourcegraph.models import QueryRequest
from mcp.server.fastmcp import FastMCP

import sys

# ---------------------------------------------------------------------------
# Configuration and Azure clients
# ---------------------------------------------------------------------------

logger = logging.getLogger("azure-finops-mcp")

mcpserver = FastMCP("FinOps Server")

SUBSCRIPTION_ID = os.getenv("AZURE_SUBSCRIPTION_ID", "").strip()

if not SUBSCRIPTION_ID:
    raise RuntimeError(
        "AZURE_SUBSCRIPTION_ID environment variable is required."
    )

DEFAULT_SCOPE = os.getenv(
    "AZURE_DEFAULT_SCOPE",
    f"/subscriptions/{SUBSCRIPTION_ID}",
)

logger.info("Initializing Azure credentials...")

credential = DefaultAzureCredential()

logger.info("Initializing Azure clients...")

cost_client = CostManagementClient(credential)
advisor_client = AdvisorManagementClient(credential, SUBSCRIPTION_ID)
consumption_client = ConsumptionManagementClient(credential, SUBSCRIPTION_ID)
resource_graph_client = ResourceGraphClient(credential)

logger.info("Azure clients initialized successfully.")

# Azure Cost Management query requests are deliberately kept to <=90 days.
QUERY_CHUNK_DAYS = 90
MAX_QUERY_DAYS = int(os.getenv("AZURE_MAX_QUERY_DAYS", "730"))
DEFAULT_CURRENCY = os.getenv("AZURE_DEFAULT_CURRENCY", "USD")
RESOURCE_GRAPH_LIMIT = int(os.getenv("AZURE_RESOURCE_GRAPH_LIMIT", "1000"))
COST_QUERY_CONCURRENCY = max(
    1, int(os.getenv("AZURE_COST_QUERY_CONCURRENCY", "2"))
)

COST_CACHE_TTL = max(0, int(os.getenv("AZURE_COST_CACHE_TTL", "300")))
ADVISOR_CACHE_TTL = max(0, int(os.getenv("AZURE_ADVISOR_CACHE_TTL", "900")))
BUDGET_CACHE_TTL = max(0, int(os.getenv("AZURE_BUDGET_CACHE_TTL", "600")))
RESOURCE_CACHE_TTL = max(0, int(os.getenv("AZURE_RESOURCE_CACHE_TTL", "1800")))

_cost_semaphore = threading.BoundedSemaphore(COST_QUERY_CONCURRENCY)
_cost_executor = ThreadPoolExecutor(
    max_workers=COST_QUERY_CONCURRENCY,
    thread_name_prefix="azure-cost-query",
)
_cache_lock = threading.RLock()
_cache: dict[tuple, tuple[float, Any]] = {}


# ---------------------------------------------------------------------------
# Generic TTL cache
# ---------------------------------------------------------------------------

def cache_get(key: tuple) -> tuple[bool, Any]:
    with _cache_lock:
        entry = _cache.get(key)
        if not entry:
            return False, None
        expires_at, value = entry
        if expires_at < time.monotonic():
            _cache.pop(key, None)
            return False, None
        return True, value


def cache_set(key: tuple, value: Any, ttl: int) -> None:
    if ttl <= 0:
        return
    with _cache_lock:
        _cache[key] = (time.monotonic() + ttl, value)


def cached_call(key: tuple, ttl: int, func, *args):
    found, value = cache_get(key)
    if found:
        logger.debug("Cache hit: %s", key[0])
        return value
    value = func(*args)
    cache_set(key, value, ttl)
    return value


# ---------------------------------------------------------------------------
# Common helpers
# ---------------------------------------------------------------------------

def resolve_scope(scope: Optional[str] = None) -> str:
    resolved = scope or DEFAULT_SCOPE
    if not isinstance(resolved, str) or not resolved.startswith("/"):
        raise ValueError(
            "Scope must be an Azure resource scope beginning with '/'."
        )
    return resolved.rstrip("/")


def parse_decimal(value: Any) -> Decimal:
    if value is None:
        return Decimal("0")
    try:
        return Decimal(str(value).strip('"'))
    except (InvalidOperation, ValueError, TypeError):
        logger.warning("Unable to parse cost value %r; treating as zero.", value)
        return Decimal("0")


def money(value: Any) -> float:
    return round(float(parse_decimal(value)), 2)


def iso_datetime(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def bounded_days(days: int, maximum: int = MAX_QUERY_DAYS) -> int:
    return max(1, min(int(days), maximum))


def bounded_top(top: int, maximum: int = 100) -> int:
    return max(1, min(int(top), maximum))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def get_column_indexes(result: Any) -> dict:
    return {
        column.name.lower(): index
        for index, column in enumerate(result.columns or [])
    }


def get_value(row: list, indexes: dict, *names: str) -> Any:
    for name in names:
        index = indexes.get(name.lower())
        if index is not None and index < len(row):
            return row[index]
    return None


def clean_value(value: Any, default: str = "Unknown") -> str:
    if value is None:
        return default
    text = str(value).strip('"')
    return text if text else default


def cost_from_row(row: list, indexes: dict) -> Decimal:
    return parse_decimal(
        get_value(
            row, indexes,
            "pretaxcost", "cost", "costusd", "totalcost",
        )
    )


def currency_from_row(row: list, indexes: dict) -> str:
    return clean_value(
        get_value(row, indexes, "currency"),
        DEFAULT_CURRENCY,
    )


def validate_tag_key(tag_key: str) -> str:
    if not tag_key or len(tag_key) > 128:
        raise ValueError("tag_key must contain between 1 and 128 characters.")
    if any(ord(char) < 32 for char in tag_key):
        raise ValueError("tag_key contains invalid control characters.")
    return tag_key


def result_rows(result: Any) -> list:
    return list(getattr(result, "rows", None) or [])


def result_columns(result: Any) -> list:
    return list(getattr(result, "columns", None) or [])


def aggregate_cost_rows(result: Any) -> dict:
    totals: dict[str, Decimal] = {}
    indexes = get_column_indexes(result)

    for row in result_rows(result):
        currency = currency_from_row(row, indexes)
        totals[currency] = totals.get(currency, Decimal("0")) + cost_from_row(
            row, indexes
        )

    by_currency = {currency: money(value) for currency, value in totals.items()}
    if len(by_currency) == 1:
        currency, total = next(iter(by_currency.items()))
        return {
            "cost": total,
            "currency": currency,
            "cost_by_currency": by_currency,
        }
    return {
        "cost": None,
        "currency": "Multiple" if by_currency else DEFAULT_CURRENCY,
        "cost_by_currency": by_currency,
        "note": (
            "Costs are reported separately because multiple currencies "
            "were returned."
        ) if by_currency else "No cost rows were returned.",
    }


# ---------------------------------------------------------------------------
# Cost Management query construction, retries and chunking
# ---------------------------------------------------------------------------

def create_cost_query(
    start: datetime,
    end: datetime,
    granularity: Optional[str] = None,
    group_by: Optional[str] = None,
    group_type: str = "Dimension",
) -> QueryDefinition:
    dataset = QueryDataset(
        granularity=granularity,
        aggregation={
            "totalCost": QueryAggregation(
                name="PreTaxCost",
                function="Sum",
            )
        },
    )

    if group_by:
        dataset.grouping = [
            QueryGrouping(type=group_type, name=group_by)
        ]

    return QueryDefinition(
        type="ActualCost",
        timeframe="Custom",
        time_period=QueryTimePeriod(
            from_property=start,
            to=end,
        ),
        dataset=dataset,
    )


def _is_retryable(exc: Exception) -> bool:
    status = getattr(exc, "status_code", None)
    if status is None:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
    return status == 429 or (isinstance(status, int) and 500 <= status <= 599)


def _retry_after_seconds(exc: Exception) -> Optional[float]:
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", {}) or {}
    value = headers.get("Retry-After") or headers.get("retry-after")
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return None


def _execute_single_cost_query(
    scope: str,
    start: datetime,
    end: datetime,
    granularity: Optional[str],
    group_by: Optional[str],
    group_type: str,
):
    query = create_cost_query(start, end, granularity, group_by, group_type)

    for attempt in range(5):
        try:
            with _cost_semaphore:
                return cost_client.query.usage(scope, query)
        except Exception as exc:
            if not _is_retryable(exc) or attempt == 4:
                logger.exception(
                    "Cost query failed: scope=%s start=%s end=%s",
                    scope, start, end,
                )
                raise

            retry_after = _retry_after_seconds(exc)
            delay = retry_after if retry_after is not None else min(
                2 ** attempt * 2 + random.uniform(0, 1), 30
            )
            logger.warning(
                "Cost query throttled/transient failure; retry %s/4 in %.1fs",
                attempt + 1, delay,
            )
            time.sleep(delay)


def _merge_query_results(results: list, granularity: Optional[str],
                         group_by: Optional[str]):
    """
    Merge chunked query results into a small result-like object.
    Rows are combined by date/group and currency, avoiding double counting.
    """
    if not results:
        return SimpleQueryResult([], [])

    columns = result_columns(results[0])
    column_names = [c.name.lower() for c in columns]
    indexes = {name: i for i, name in enumerate(column_names)}

    cost_idx = next(
        (indexes[n] for n in ("pretaxcost", "cost", "costusd", "totalcost")
         if n in indexes),
        None,
    )
    currency_idx = indexes.get("currency")
    date_idx = indexes.get("usagedate", indexes.get("date"))
    group_idx = indexes.get(group_by.lower()) if group_by else None

    merged: dict[tuple, list] = {}
    for result in results:
        current_indexes = get_column_indexes(result)
        for row in result_rows(result):
            date_value = (
                get_value(row, current_indexes, "UsageDate", "Date")
                if granularity else None
            )
            group_value = (
                get_value(row, current_indexes, group_by)
                if group_by else None
            )
            currency_value = currency_from_row(row, current_indexes)
            key = (date_value, group_value, currency_value)
            if key not in merged:
                merged[key] = list(row)
            elif cost_idx is not None and cost_idx < len(merged[key]):
                merged[key][cost_idx] = (
                    parse_decimal(merged[key][cost_idx])
                    + cost_from_row(row, current_indexes)
                )

    output_rows = list(merged.values())
    if cost_idx is not None:
        for row in output_rows:
            row[cost_idx] = float(parse_decimal(row[cost_idx]))
    return SimpleQueryResult(columns, output_rows)


class SimpleQueryResult:
    def __init__(self, columns: list, rows: list):
        self.columns = columns
        self.rows = rows


def execute_cost_query(
    scope: str,
    start: datetime,
    end: datetime,
    granularity: Optional[str] = None,
    group_by: Optional[str] = None,
    group_type: str = "Dimension",
):
    """Execute a cached query, splitting ranges into <=90-day chunks."""
    scope = resolve_scope(scope)
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    start = start.astimezone(timezone.utc)
    end = end.astimezone(timezone.utc)

    if end <= start:
        raise ValueError("Query end must be later than query start.")

    key = (
        "cost",
        scope,
        start.isoformat(),
        end.isoformat(),
        granularity,
        group_by,
        group_type,
    )
    found, value = cache_get(key)
    if found:
        return value

    chunks = []
    cursor = start
    while cursor < end:
        chunk_end = min(cursor + timedelta(days=QUERY_CHUNK_DAYS), end)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end

    results = [
        _execute_single_cost_query(
            scope, chunk_start, chunk_end,
            granularity, group_by, group_type,
        )
        for chunk_start, chunk_end in chunks
    ]

    merged = results[0] if len(results) == 1 else _merge_query_results(
        results, granularity, group_by
    )
    cache_set(key, merged, COST_CACHE_TTL)
    return merged


def query_total_cost(scope: str, start: datetime, end: datetime) -> dict:
    return aggregate_cost_rows(execute_cost_query(scope, start, end))


def parse_daily_costs(result: Any) -> list:
    indexes = get_column_indexes(result)
    output = []
    for row in result_rows(result):
        usage_date = get_value(row, indexes, "UsageDate", "Date")
        output.append({
            "usage_date": (
                str(usage_date).strip('"') if usage_date is not None else None
            ),
            "cost": money(cost_from_row(row, indexes)),
            "currency": currency_from_row(row, indexes),
        })
    return output


def parse_grouped_costs(result: Any, dimension_name: str) -> list:
    indexes = get_column_indexes(result)
    output = []
    for row in result_rows(result):
        output.append({
            dimension_name: clean_value(
                get_value(row, indexes, dimension_name)
            ),
            "cost": money(cost_from_row(row, indexes)),
            "currency": currency_from_row(row, indexes),
        })
    return output


def query_grouped_costs(
    scope: str,
    start: datetime,
    end: datetime,
    dimension: str,
    group_type: str = "Dimension",
) -> list:
    result = execute_cost_query(
        scope, start, end, group_by=dimension, group_type=group_type
    )
    return parse_grouped_costs(result, dimension)


def get_cost_data_bundle(
    days: int = 30,
    scope: Optional[str] = None,
    include_daily: bool = True,
) -> dict:
    """Synchronous shared data retrieval; each distinct query is cached."""
    days = bounded_days(days)
    resolved_scope = resolve_scope(scope)
    end = utc_now()
    start = end - timedelta(days=days)

    # Run independent query shapes concurrently, bounded by the configured
    # executor and the Cost Management semaphore.
    futures = {
        "total": _cost_executor.submit(
            query_total_cost, resolved_scope, start, end
        ),
        "services": _cost_executor.submit(
            query_grouped_costs, resolved_scope, start, end, "ServiceName"
        ),
        "resource_groups": _cost_executor.submit(
            query_grouped_costs, resolved_scope, start, end,
            "ResourceGroupName"
        ),
    }
    if include_daily:
        futures["daily_result"] = _cost_executor.submit(
            execute_cost_query, resolved_scope, start, end, "Daily"
        )

    total = futures["total"].result()
    services = futures["services"].result()
    groups = futures["resource_groups"].result()
    daily = (
        parse_daily_costs(futures["daily_result"].result())
        if include_daily else []
    )

    return {
        "scope": resolved_scope,
        "start": start,
        "end": end,
        "total": total,
        "services": services,
        "resource_groups": groups,
        "daily": daily,
        "cost_query_types": 4 if include_daily else 3,
    }


# ---------------------------------------------------------------------------
# Cached non-cost data sources
# ---------------------------------------------------------------------------

def _get_advisor_recommendations_uncached() -> list:
    recommendations = []
    for recommendation in advisor_client.recommendations.list():
        category = str(recommendation.category or "").lower()
        if "cost" not in category:
            continue

        description = recommendation.short_description
        metadata = recommendation.resource_metadata
        recommendations.append({
            "impact": str(recommendation.impact) if recommendation.impact else None,
            "problem": description.problem if description else None,
            "solution": description.solution if description else None,
            "resource_id": metadata.resource_id if metadata else None,
            "recommendation_type_id": (
                str(recommendation.recommendation_type_id)
                if recommendation.recommendation_type_id else None
            ),
            "last_updated": (
                recommendation.last_updated.isoformat()
                if recommendation.last_updated else None
            ),
        })
        if len(recommendations) >= 100:
            break
    return recommendations


def get_advisor_recommendations() -> list:
    return cached_call(
        ("advisor", SUBSCRIPTION_ID),
        ADVISOR_CACHE_TTL,
        _get_advisor_recommendations_uncached,
    )


def _list_existing_budgets_uncached(scope: str) -> list:
    output = []
    for budget in consumption_client.budgets.list(scope):
        current_spend = getattr(budget, "current_spend", None)
        forecast_spend = getattr(budget, "forecast_spend", None)
        time_period = getattr(budget, "time_period", None)

        output.append({
            "name": budget.name,
            "amount": money(getattr(budget, "amount", 0)),
            "time_grain": str(getattr(budget, "time_grain", None)),
            "category": str(getattr(budget, "category", None)),
            "start_date": (
                time_period.start_date.isoformat()
                if time_period and time_period.start_date else None
            ),
            "end_date": (
                time_period.end_date.isoformat()
                if time_period and time_period.end_date else None
            ),
            "current_spend": (
                money(current_spend.amount)
                if current_spend and current_spend.amount is not None else None
            ),
            "current_spend_unit": (
                current_spend.unit if current_spend else None
            ),
            "forecast_spend": (
                money(forecast_spend.amount)
                if forecast_spend and forecast_spend.amount is not None else None
            ),
            "forecast_spend_unit": (
                forecast_spend.unit if forecast_spend else None
            ),
        })
    return output


def list_existing_budgets(scope: str) -> list:
    return cached_call(
        ("budgets", scope),
        BUDGET_CACHE_TTL,
        _list_existing_budgets_uncached,
        scope,
    )


def _run_resource_graph_query_uncached(query: str) -> list:
    request = QueryRequest(
        subscriptions=[SUBSCRIPTION_ID],
        query=query,
        options={"$top": RESOURCE_GRAPH_LIMIT},
    )
    response = resource_graph_client.resources(request)
    data = getattr(response, "data", None)
    if data is None:
        return []
    return data if isinstance(data, list) else list(data)


def run_resource_graph_query(query: str) -> list:
    return cached_call(
        ("resource_graph", query),
        RESOURCE_CACHE_TTL,
        _run_resource_graph_query_uncached,
        query,
    )


def get_resource_inventory_data() -> list:
    query = f"""
Resources
| project id, name, type, resourceGroup, location, tags
| limit {RESOURCE_GRAPH_LIMIT}
"""
    return run_resource_graph_query(query)


def calculate_tag_compliance(
    resources: list,
    required_tags: Optional[list[str]] = None,
) -> dict:
    required_tags = required_tags or ["owner", "environment", "costCenter"]
    for key in required_tags:
        validate_tag_key(key)

    compliant = []
    non_compliant = []
    for resource in resources:
        tags = resource.get("tags") or {}
        missing = [key for key in required_tags if not tags.get(key)]
        item = {
            "id": resource.get("id"),
            "name": resource.get("name"),
            "type": resource.get("type"),
            "resource_group": resource.get("resourceGroup"),
            "missing_tags": missing,
        }
        (non_compliant if missing else compliant).append(item)

    total = len(resources)
    return {
        "total_resources": total,
        "compliant_resources": len(compliant),
        "non_compliant_resources": len(non_compliant),
        "tag_compliance_percent": (
            round(len(compliant) / total * 100, 2) if total else None
        ),
        "required_tags": required_tags,
        "non_compliant": non_compliant,
        "note": (
            "Resource Graph results are limited by configured query limits "
            "and caller permissions."
        ),
    }


# ---------------------------------------------------------------------------
# Analytics helpers (operate only on already retrieved data)
# ---------------------------------------------------------------------------

def calculate_anomalies(daily: list, sensitivity_percent: float = 30.0) -> list:
    sensitivity_percent = max(1.0, min(float(sensitivity_percent), 500.0))
    ordered = sorted(daily, key=lambda x: str(x.get("usage_date") or ""))
    anomalies = []

    for index in range(7, len(ordered)):
        history = [
            float(item["cost"])
            for item in ordered[max(0, index - 7):index]
            if item.get("cost") is not None
        ]
        if len(history) < 4:
            continue

        baseline = statistics.median(history)
        current = float(ordered[index].get("cost") or 0)
        if baseline <= 0:
            continue

        change = (current - baseline) / baseline * 100
        if change >= sensitivity_percent:
            anomalies.append({
                "usage_date": ordered[index].get("usage_date"),
                "actual_cost": round(current, 2),
                "baseline_cost": round(baseline, 2),
                "increase_percent": round(change, 2),
                "currency": ordered[index].get("currency"),
                "severity": (
                    "High" if change >= 100
                    else "Medium" if change >= 50 else "Low"
                ),
            })
    return anomalies


def calculate_forecast(daily: list, forecast_days: int = 30) -> dict:
    valid = [x for x in daily if x.get("cost") is not None]
    if len(valid) < 3:
        return {
            "status": "Insufficient data",
            "message": "At least three daily cost observations are required.",
            "observations": len(valid),
        }

    currencies = {x["currency"] for x in valid}
    if len(currencies) != 1:
        return {
            "status": "Multiple currencies",
            "message": "Forecast not calculated across multiple currencies.",
            "currencies": sorted(currencies),
        }

    values = [float(x["cost"]) for x in valid]
    average_daily = statistics.mean(values)
    x_values = list(range(len(values)))
    x_mean = statistics.mean(x_values)
    y_mean = statistics.mean(values)
    denominator = sum((x - x_mean) ** 2 for x in x_values)
    slope = (
        sum((x - x_mean) * (y - y_mean)
            for x, y in zip(x_values, values)) / denominator
        if denominator else 0
    )

    return {
        "status": "Estimated",
        "method": "Recent daily average with linear trend indicator",
        "historical_days": len(valid),
        "forecast_days": forecast_days,
        "currency": next(iter(currencies)),
        "average_daily_cost": round(average_daily, 2),
        "projected_cost": round(average_daily * forecast_days, 2),
        "daily_trend_slope": round(slope, 4),
        "trend_direction": (
            "Increasing" if slope > 0.01
            else "Decreasing" if slope < -0.01 else "Stable"
        ),
        "warning": (
            "Local statistical estimate, not the official Azure forecast. "
            "It does not account for future reservations, credits, usage "
            "changes or billing adjustments."
        ),
    }


# ---------------------------------------------------------------------------
# MCP tools 1-16 (existing tool names retained)
# ---------------------------------------------------------------------------

@mcpserver.tool()
def current_time():
    """Return the current date and time."""
    return datetime.now().astimezone().strftime("%d-%m-%Y %H:%M:%S %Z")


@mcpserver.tool()
def generate_password(length: int = 16):
    """Return a cryptographically secure password."""
    length = max(8, min(int(length), 128))
    characters = string.ascii_letters + string.digits + string.punctuation
    return "".join(secrets.choice(characters) for _ in range(length))


@mcpserver.tool()
async def get_current_month_cost(scope: Optional[str] = None) -> dict:
    """Gets current month-to-date Azure actual cost."""
    now = utc_now()
    first_day = now.replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    result = await asyncio.to_thread(
        query_total_cost, resolve_scope(scope), first_day, now
    )
    return {
        "period": "CurrentMonthToDate",
        "start": iso_datetime(first_day),
        "end": iso_datetime(now),
        **result,
    }


@mcpserver.tool()
async def get_daily_cost_trend(
    days: int = 30,
    scope: Optional[str] = None,
) -> list:
    """Gets daily Azure actual cost; longer ranges are chunked into <=90-day queries."""
    days = bounded_days(days)
    end = utc_now()
    start = end - timedelta(days=days)
    result = await asyncio.to_thread(
        execute_cost_query, resolve_scope(scope), start, end, "Daily"
    )
    return parse_daily_costs(result)


@mcpserver.tool()
async def get_top_services_by_cost(
    days: int = 30,
    top: int = 10,
    scope: Optional[str] = None,
) -> list:
    """Gets highest-cost Azure services for a date range."""
    days, top = bounded_days(days), bounded_top(top, 25)
    end = utc_now()
    rows = await asyncio.to_thread(
        query_grouped_costs,
        resolve_scope(scope), end - timedelta(days=days), end, "ServiceName",
    )
    return sorted(rows, key=lambda x: x["cost"], reverse=True)[:top]


@mcpserver.tool()
async def get_top_resource_groups_by_cost(
    days: int = 30,
    top: int = 10,
    scope: Optional[str] = None,
) -> list:
    """Gets highest-cost Azure resource groups."""
    days, top = bounded_days(days), bounded_top(top, 25)
    end = utc_now()
    rows = await asyncio.to_thread(
        query_grouped_costs,
        resolve_scope(scope), end - timedelta(days=days), end,
        "ResourceGroupName",
    )
    return sorted(rows, key=lambda x: x["cost"], reverse=True)[:top]


@mcpserver.tool()
async def get_cost_saving_suggestions() -> list:
    """Returns cached Azure Advisor cost recommendations; no changes are applied."""
    return await asyncio.to_thread(get_advisor_recommendations)


@mcpserver.tool()
async def get_cost_optimization_summary(
    days: int = 30,
    scope: Optional[str] = None,
) -> dict:
    """Combines spend, major cost areas and Advisor opportunities."""
    days = bounded_days(days)
    data = await asyncio.to_thread(
        get_cost_data_bundle, days, scope, False
    )
    suggestions = await asyncio.to_thread(get_advisor_recommendations)

    return {
        "current_month_cost": await get_current_month_cost(scope),
        "top_services": sorted(
            data["services"], key=lambda x: x["cost"], reverse=True
        )[:5],
        "top_resource_groups": sorted(
            data["resource_groups"], key=lambda x: x["cost"], reverse=True
        )[:5],
        "savings_suggestions": suggestions[:10],
        "analysis_period": {
            "start": iso_datetime(data["start"]),
            "end": iso_datetime(data["end"]),
            "days": days,
        },
        "notes": [
            "Validate Azure Advisor recommendations before applying changes.",
            "Prioritize high-impact idle, underutilized or oversized resources.",
            "Investigate services and resource groups with unusual cost growth.",
        ],
    }


@mcpserver.tool()
async def get_cost_by_tag(
    tag_key: str,
    days: int = 30,
    top: int = 50,
    scope: Optional[str] = None,
) -> list:
    """Groups Azure cost by a tag key."""
    validate_tag_key(tag_key)
    days, top = bounded_days(days), bounded_top(top)
    end = utc_now()
    rows = await asyncio.to_thread(
        query_grouped_costs,
        resolve_scope(scope), end - timedelta(days=days), end,
        tag_key, "Tag",
    )
    return sorted(rows, key=lambda x: x["cost"], reverse=True)[:top]


@mcpserver.tool()
async def get_cost_allocation(
    dimension: str = "ResourceGroupName",
    days: int = 30,
    top: int = 50,
    scope: Optional[str] = None,
) -> dict:
    """Allocates spend by a supported Cost Management dimension."""
    allowed_dimensions = {
        "ServiceName", "ResourceGroupName", "ResourceLocation",
        "MeterCategory", "ResourceType", "SubscriptionName",
        "ChargeType", "PricingModel", "PublisherType",
    }
    if dimension not in allowed_dimensions:
        raise ValueError(
            f"Unsupported dimension. Choose one of: {sorted(allowed_dimensions)}"
        )

    days, top = bounded_days(days), bounded_top(top)
    end = utc_now()
    rows = await asyncio.to_thread(
        query_grouped_costs,
        resolve_scope(scope), end - timedelta(days=days), end, dimension,
    )
    rows = sorted(rows, key=lambda x: x["cost"], reverse=True)
    return {
        "dimension": dimension,
        "period_days": days,
        "items": rows[:top],
        "returned_items": min(len(rows), top),
    }


@mcpserver.tool()
async def get_azure_budgets(scope: Optional[str] = None) -> list:
    """Lists existing Azure budgets and spend information."""
    return await asyncio.to_thread(
        list_existing_budgets, resolve_scope(scope)
    )


@mcpserver.tool()
async def get_budget_utilization(scope: Optional[str] = None) -> list:
    """Calculates utilization for existing budgets where spend is available."""
    budgets = await get_azure_budgets(scope)
    output = []
    for budget in budgets:
        amount = budget.get("amount") or 0
        actual = budget.get("current_spend")
        utilization = (
            round((actual / amount) * 100, 2)
            if amount > 0 and actual is not None else None
        )
        remaining = (
            round(amount - actual, 2)
            if amount > 0 and actual is not None else None
        )
        output.append({
            **budget,
            "utilization_percent": utilization,
            "remaining_budget": remaining,
            "status": (
                "Over budget" if utilization is not None and utilization >= 100
                else "Near budget" if utilization is not None and utilization >= 80
                else "Within budget" if utilization is not None
                else "Spend unavailable"
            ),
        })
    return output


@mcpserver.tool()
async def get_cost_forecast_estimate(
    days: int = 30,
    forecast_days: int = 30,
    scope: Optional[str] = None,
) -> dict:
    """Local statistical forecast from recent daily actual costs."""
    days = bounded_days(days)
    forecast_days = bounded_days(forecast_days)
    daily = await get_daily_cost_trend(days, scope)
    return calculate_forecast(daily, forecast_days)


@mcpserver.tool()
async def detect_cost_anomalies(
    days: int = 30,
    sensitivity_percent: float = 30.0,
    scope: Optional[str] = None,
) -> dict:
    """Flags daily cost spikes against a trailing seven-observation baseline."""
    days = bounded_days(days)
    daily = await get_daily_cost_trend(days, scope)
    anomalies = calculate_anomalies(daily, sensitivity_percent)
    return {
        "period_days": days,
        "sensitivity_percent": max(1.0, min(float(sensitivity_percent), 500.0)),
        "anomaly_count": len(anomalies),
        "anomalies": anomalies,
        "method": "Trailing seven-observation median baseline",
        "warning": (
            "Statistical signals only. Validate against deployments, traffic, "
            "pricing changes, credits and billing adjustments."
        ),
    }


@mcpserver.tool()
async def get_resource_inventory(
    resource_type: Optional[str] = None,
) -> list:
    """Lists Azure resources and tags using Azure Resource Graph."""
    if resource_type:
        safe_type = resource_type.replace("'", "").replace('"', "")
        query = f"""
Resources
| where type =~ '{safe_type}'
| project id, name, type, resourceGroup, location, tags
| limit {RESOURCE_GRAPH_LIMIT}
"""
    else:
        query = f"""
Resources
| project id, name, type, resourceGroup, location, tags
| limit {RESOURCE_GRAPH_LIMIT}
"""
    return await asyncio.to_thread(run_resource_graph_query, query)


@mcpserver.tool()
async def get_tag_compliance(
    required_tags: Optional[list[str]] = None,
) -> dict:
    """Checks resource inventory for missing required tags."""
    resources = await asyncio.to_thread(get_resource_inventory_data)
    return calculate_tag_compliance(resources, required_tags)


@mcpserver.tool()
async def get_finops_kpis(
    days: int = 30,
    scope: Optional[str] = None,
) -> dict:
    """Returns baseline FinOps KPIs using shared/cached cost query results."""
    days = bounded_days(days)
    data = await asyncio.to_thread(
        get_cost_data_bundle, days, scope, False
    )
    tag_status = await get_tag_compliance()
    total = data["total"]
    total_cost = total.get("cost")

    return {
        "period": {
            "start": iso_datetime(data["start"]),
            "end": iso_datetime(data["end"]),
            "days": days,
        },
        "total_cost": total,
        "average_daily_cost": (
            round(total_cost / days, 2) if total_cost is not None else None
        ),
        "top_services": sorted(
            data["services"], key=lambda x: x["cost"], reverse=True
        )[:10],
        "top_resource_groups": sorted(
            data["resource_groups"], key=lambda x: x["cost"], reverse=True
        )[:10],
        "tag_compliance_percent": tag_status.get("tag_compliance_percent"),
        "resource_tag_compliance": {
            "compliant": tag_status.get("compliant_resources"),
            "non_compliant": tag_status.get("non_compliant_resources"),
        },
        "currency": total.get("currency"),
    }


@mcpserver.tool()
async def get_finops_report(
    days: int = 30,
    scope: Optional[str] = None,
    include_daily: bool = True,
) -> dict:
    """
    Consolidated read-only FinOps report.
    Cost Management results are fetched once per distinct query and reused
    for trend, forecast and anomaly calculations.
    """
    days = bounded_days(days)
    resolved_scope = resolve_scope(scope)

    # Exactly 3 core Cost Management queries, plus one optional daily query.
    data = await asyncio.to_thread(
        get_cost_data_bundle, days, resolved_scope, include_daily
    )

    # Independent services are called once and cached for subsequent requests.
    budgets, recommendations, resources = await asyncio.gather(
        get_budget_utilization(resolved_scope),
        get_cost_saving_suggestions(),
        asyncio.to_thread(get_resource_inventory_data),
    )
    governance = calculate_tag_compliance(resources)

    daily = data["daily"]
    forecast = (
        calculate_forecast(daily, 30)
        if include_daily else {
            "status": "Not requested",
            "message": "Set include_daily=true to calculate a daily trend forecast.",
        }
    )
    anomalies = (
        calculate_anomalies(daily, 30)
        if include_daily else []
    )

    return {
        "report_generated_at": iso_datetime(utc_now()),
        "subscription_id": SUBSCRIPTION_ID,
        "scope": resolved_scope,
        "period_days": days,
        "period": {
            "start": iso_datetime(data["start"]),
            "end": iso_datetime(data["end"]),
        },
        "cost_query_types": data["cost_query_types"],
        "cost_optimization_summary": {
            "total_cost": data["total"],
            "top_services": sorted(
                data["services"], key=lambda x: x["cost"], reverse=True
            )[:10],
            "top_resource_groups": sorted(
                data["resource_groups"], key=lambda x: x["cost"], reverse=True
            )[:10],
            "daily_costs": daily,
        },
        "budgets": budgets,
        "anomalies": {
            "anomaly_count": len(anomalies),
            "anomalies": anomalies,
        },
        "forecast_estimate": forecast,
        "tag_governance": governance,
        "advisor_recommendations": recommendations[:25],
        "read_only": True,
        "limitations": [
            "Forecast is a local statistical estimate, not the official Azure forecast.",
            "Anomalies are heuristic signals, not confirmed billing anomalies.",
            "Budget data is limited to budgets visible at the requested scope.",
            "Resource Graph inventory is subject to permissions and query limits.",
            "Historical cost requests are split into windows of at most 90 days.",
            "No resource, tag, policy, budget or billing configuration is modified.",
        ],
    }


if __name__ == "__main__":
    mcpserver.run(transport="stdio")
