-- CapEx rate by quarter and hardware category: actual cost per unit received vs. the planned rate.
-- This is the input to the next rate-planning cycle. The FX column shows how much of the rate change came from
-- currency moves on non-USD POs (PO price at the order-date rate vs. at the plan-year average rate).
with rcv as (
    select concat(year(r.received_date), '-Q', quarter(r.received_date)) as quarter, p.category, p.currency,
           r.received_qty as units, r.received_qty * p.unit_price_usd as spend_usd,
           r.received_qty * p.unit_price * coalesce(fx.avg_rate, 1.0) as spend_at_avg_fx_usd
    from receipts r join purchase_orders p on p.po_id = r.po_id and p.po_line = r.po_line
    left join (select year(order_date) as yr, currency, sum(unit_price_usd * qty) / sum(unit_price * qty) as avg_rate
               from purchase_orders where currency <> 'USD' group by 1, 2) fx
      on fx.currency = p.currency and fx.yr = year(r.received_date)
    where r.received_date <= date'2026-11-30'
), actual as (
    select quarter, category, sum(units) as actual_units, sum(spend_usd) as actual_spend_usd,
           sum(spend_usd) - sum(spend_at_avg_fx_usd) as fx_effect_usd,
           sum(case when currency <> 'USD' then spend_usd else 0 end) / sum(spend_usd) as non_usd_share
    from rcv group by 1, 2
), plan as (
    select concat(substr(plan_month, 1, 4), '-Q', cast(ceil(cast(substr(plan_month, 6, 2) as int) / 3.0) as int)) as quarter, category,
           sum(planned_units) as planned_units, sum(planned_units * planned_unit_price_usd) as plan_spend_usd
    from capex_plan where plan_month <= '2026-11' group by 1, 2
)
select p.quarter, p.category, p.planned_units, round(p.plan_spend_usd / p.planned_units, 2) as plan_rate_usd,
       a.actual_units, round(a.actual_spend_usd / a.actual_units, 2) as actual_rate_usd,
       round(a.actual_spend_usd / a.actual_units / (p.plan_spend_usd / p.planned_units) - 1, 4) as rate_variance_pct,
       a.actual_spend_usd, p.plan_spend_usd, round(a.fx_effect_usd, 2) as fx_effect_usd, round(a.non_usd_share, 4) as non_usd_share
from plan p join actual a on a.quarter = p.quarter and a.category = p.category
