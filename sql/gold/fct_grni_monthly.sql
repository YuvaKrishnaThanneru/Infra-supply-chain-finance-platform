-- Received-not-invoiced accrual at each month end: value received at PO price minus value already invoiced, by line.
-- Tuned version (see docs/performance.md): v1 joined every month end to every receipt and invoice with a date range
-- (a nested-loop join that grows with months x rows). Here each source is first rolled up to one row per line per
-- month, every line gets a month spine from its first receipt, and running totals come from window functions,
-- so every join is an equi-join on (po_id, po_line, month).
with rm as (
    select po_id, po_line, last_day(received_date) as month_end, sum(received_qty) as rq, max(received_date) as last_rcv
    from receipts group by 1, 2, 3
), im as (
    select po_id, po_line, last_day(invoice_date) as month_end, sum(billed_qty) as iq
    from invoices where invoice_date <= date'2026-11-30' group by 1, 2, 3
), spine as (
    select po_id, po_line, last_day(m) as month_end
    from (select po_id, po_line, min(month_end) as first_month from rm group by 1, 2)
    lateral view explode(sequence(trunc(first_month, 'MM'), date'2026-11-01', interval 1 month)) t as m
), running as (
    select s.po_id, s.po_line, s.month_end,
           sum(coalesce(rm.rq, 0)) over w as rq,
           sum(coalesce(im.iq, 0)) over w as iq,
           max(rm.last_rcv) over w as last_rcv
    from spine s
    left join rm on rm.po_id = s.po_id and rm.po_line = s.po_line and rm.month_end = s.month_end
    left join im on im.po_id = s.po_id and im.po_line = s.po_line and im.month_end = s.month_end
    window w as (partition by s.po_id, s.po_line order by s.month_end rows between unbounded preceding and current row)
), lines as (
    select r.month_end, p.region, p.supplier_id, p.category,
           greatest(r.rq - r.iq, 0) * p.unit_price_usd as grni_usd,
           datediff(r.month_end, r.last_rcv) as days_since_receipt
    from running r join purchase_orders p on p.po_id = r.po_id and p.po_line = r.po_line
)
select month_end, region, supplier_id, category,
       case when days_since_receipt <= 30 then '0-30' when days_since_receipt <= 60 then '31-60' when days_since_receipt <= 90 then '61-90' else '90+' end as aging_bucket,
       round(sum(grni_usd), 2) as grni_usd, sum(case when grni_usd > 0 then 1 else 0 end) as open_lines
from lines where grni_usd > 0
group by 1, 2, 3, 4, 5
