-- CapEx actuals (hardware received, at PO price in USD) vs. plan by month, region and category,
-- split into volume and price variance: plan + volume variance + price variance = actual.
with actual as (
    select date_format(r.received_date, 'yyyy-MM') as month, p.region, p.category,
           sum(r.received_qty) as actual_units, sum(r.received_qty * p.unit_price_usd) as actual_spend_usd
    from receipts r join purchase_orders p on p.po_id = r.po_id and p.po_line = r.po_line
    group by 1, 2, 3
)
select pl.plan_month as month, pl.region, pl.category, pl.planned_units, pl.planned_unit_price_usd,
       pl.planned_units * pl.planned_unit_price_usd as plan_spend_usd,
       coalesce(a.actual_units, 0) as actual_units, coalesce(a.actual_spend_usd, 0) as actual_spend_usd,
       (coalesce(a.actual_units, 0) - pl.planned_units) * pl.planned_unit_price_usd as volume_variance_usd,
       coalesce(a.actual_spend_usd, 0) - coalesce(a.actual_units, 0) * pl.planned_unit_price_usd as price_variance_usd
from capex_plan pl left join actual a on a.month = pl.plan_month and a.region = pl.region and a.category = pl.category
where pl.plan_month <= '2026-11'
