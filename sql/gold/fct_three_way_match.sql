-- One row per PO line: what was ordered, received and invoiced, and whether the three agree.
with po as (
    select po_id, po_line, supplier_id, region, site, category, qty as ordered_qty, unit_price, currency, unit_price_usd, order_date, promised_date
    from purchase_orders
), rc as (
    select po_id, po_line, sum(received_qty) as received_qty, min(received_date) as first_received, max(received_date) as last_received
    from receipts group by po_id, po_line
), iv as (
    select i.po_id, i.po_line, sum(i.billed_qty) as invoiced_qty, sum(i.billed_amount_usd) as invoiced_usd,
           max(abs(i.billed_unit_price / p.unit_price - 1)) as max_price_deviation
    from invoices i join po p on p.po_id = i.po_id and p.po_line = i.po_line
    group by i.po_id, i.po_line
)
select po.*, coalesce(rc.received_qty, 0) as received_qty, rc.first_received, coalesce(iv.invoiced_qty, 0) as invoiced_qty,
       coalesce(iv.invoiced_usd, 0) as invoiced_usd, iv.max_price_deviation,
       case when coalesce(iv.invoiced_qty, 0) > 0 and coalesce(rc.received_qty, 0) = 0 then 'Invoiced, not received'
            when coalesce(rc.received_qty, 0) > po.ordered_qty then 'Over-received'
            when iv.max_price_deviation > 0.02 then 'Price variance'
            when coalesce(iv.invoiced_qty, 0) > coalesce(rc.received_qty, 0) then 'Billed more than received'
            when coalesce(rc.received_qty, 0) > 0 and coalesce(iv.invoiced_qty, 0) = coalesce(rc.received_qty, 0) then 'Matched'
            when coalesce(rc.received_qty, 0) > coalesce(iv.invoiced_qty, 0) then 'Received, not fully invoiced'
            else 'Open' end as match_status
from po left join rc on rc.po_id = po.po_id and rc.po_line = po.po_line
        left join iv on iv.po_id = po.po_id and iv.po_line = po.po_line
