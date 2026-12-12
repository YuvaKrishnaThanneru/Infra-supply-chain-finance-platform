-- Straight-line depreciation: hardware goes into service 21 days after receipt and depreciates monthly
-- from the following month over its category's useful life.
with assets as (
    select r.receipt_id, p.region, p.category, r.received_qty * p.unit_price_usd as capitalized_usd,
           date_add(r.received_date, 21) as in_service_date,
           case p.category when 'Servers' then 72 when 'Networking' then 72 when 'Storage' then 60 else 120 end as life_months
    from receipts r join purchase_orders p on p.po_id = r.po_id and p.po_line = r.po_line
), sched as (
    select a.*, explode(sequence(add_months(trunc(in_service_date, 'MM'), 1), date'2026-11-01', interval 1 month)) as dep_month
    from assets a where add_months(trunc(in_service_date, 'MM'), 1) <= date'2026-11-01'
)
select date_format(dep_month, 'yyyy-MM') as month, region, category,
       round(sum(capitalized_usd / life_months), 2) as depreciation_usd, count(*) as assets_depreciating
from sched where months_between(dep_month, trunc(in_service_date, 'MM')) <= life_months
group by 1, 2, 3
