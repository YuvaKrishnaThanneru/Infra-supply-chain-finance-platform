"""A governed data tool for finance AI agents.

Agents don't write SQL against the lake, and they don't pick their own permissions: every call runs as a role
from catalog/access_policies.yaml that the calling application binds to the user's session (see tool_for). They call query_metric with a metric from catalog/metrics.yaml,
optional dimensions it allows, and an optional period filter; the tool builds the SQL from the catalog.
Unknown metrics or dimensions are refused with the valid options, so an agent's answer always uses the
same definition as the dashboards. TOOLS is the JSON schema to hand to a model with tool use.
"""
from difflib import get_close_matches
from pathlib import Path
import duckdb
import yaml

ROOT = Path(__file__).resolve().parents[1]
CATALOG = yaml.safe_load(open(ROOT / "catalog/metrics.yaml"))["metrics"]
POLICIES = yaml.safe_load(open(ROOT / "catalog/access_policies.yaml"))["roles"]


class Refused(ValueError):
    pass


def query_metric(metric, group_by=None, period_from=None, period_to=None, limit=50, *, role):
    if role not in POLICIES:
        raise Refused(f"Unknown role '{role}'.")
    pol = POLICIES[role]
    if metric not in CATALOG:
        hint = get_close_matches(metric, CATALOG, n=2)
        raise Refused(f"'{metric}' is not a governed metric." + (f" Did you mean {', '.join(hint)}?" if hint else "") + f" Options: {', '.join(CATALOG)}")
    if pol["metrics"] != "all" and metric not in pol["metrics"]:
        raise Refused(f"Role '{role}' can't see {metric}. It can see: {', '.join(pol['metrics'])}")
    m = CATALOG[metric]
    group_by = group_by or []
    denied = [g for g in group_by if g in pol.get("deny_dimensions", [])]
    if denied:
        raise Refused(f"Role '{role}' can't break {metric} down by {', '.join(denied)}.")
    bad = [g for g in group_by if g not in m["dimensions"] + [m["time"]]]
    if bad:
        raise Refused(f"{metric} can be grouped by {', '.join(m['dimensions'] + [m['time']])}, not {', '.join(bad)}")
    where, params = [], []
    for col, allowed in pol.get("row_filter", {}).items():
        if col not in m["dimensions"]:      # a filter that can't be applied means no access, never unfiltered access
            raise Refused(f"Role '{role}' is limited by {col}, and {metric} has no {col} column.")
        where.append(f"{col} in ({', '.join('?' for _ in allowed)})"); params += list(allowed)
    if period_from:
        where.append(f"cast({m['time']} as varchar) >= ?"); params.append(str(period_from))
    if period_to:
        where.append(f"cast({m['time']} as varchar) <= ?"); params.append(str(period_to))
    cols = ", ".join(group_by)
    sql = (f"select {cols + ', ' if cols else ''}{m['expr']} as {metric} from read_parquet('{ROOT}/lake/gold/{m['table']}/*.parquet')"
           + (f" where {' and '.join(where)}" if where else "") + (f" group by {cols} order by {metric} desc" if cols else "") + f" limit {int(limit)}")
    return duckdb.connect().execute(sql, params).df().to_dict("records")


def tool_for(role):
    """What the application hands the agent: query_metric with the user's role already bound."""
    if role not in POLICIES:
        raise Refused(f"Unknown role '{role}'.")
    return lambda **kw: query_metric(**kw, role=role)


TOOLS = [{"name": "query_metric", "description": "Query a governed supply chain finance metric. Never write SQL.",
          "input_schema": {"type": "object", "properties": {
              "metric": {"type": "string", "enum": list(CATALOG)},
              "group_by": {"type": "array", "items": {"type": "string"}},
              "period_from": {"type": "string"}, "period_to": {"type": "string"}, "limit": {"type": "integer"}},
              "required": ["metric"]}}]
