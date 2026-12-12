-- Received-not-invoiced accrual at each month end: value received at PO price minus value already invoiced, by line.
with months as (
    select last_day(m) as month_end from (select explode(sequence(date'2025-01-01', date'2026-11-01', interval 1 month)) as m)
), r as (
    select m.month_end, x.po_id, x.po_line, sum(x.received_qty) as rq, max(x.received_date) as last_rcv
    from months m join receipts x on x.received_date <= m.month_end group by m.month_end, x.po_id, x.po_line
), i as (
    select m.month_end, x.po_id, x.po_line, sum(x.billed_qty) as iq
    from months m join invoices x on x.invoice_date <= m.month_end group by m.month_end, x.po_id, x.po_line
), lines as (
    select r.month_end, p.region, p.supplier_id, p.category,
           greatest(r.rq - coalesce(i.iq, 0), 0) * p.unit_price_usd as grni_usd,
           datediff(r.month_end, r.last_rcv) as days_since_receipt
    from r join purchase_orders p on p.po_id = r.po_id and p.po_line = r.po_line
    left join i on i.month_end = r.month_end and i.po_id = r.po_id and i.po_line = r.po_line
)
select month_end, region, supplier_id, category,
       case when days_since_receipt <= 30 then '0-30' when days_since_receipt <= 60 then '31-60' when days_since_receipt <= 90 then '61-90' else '90+' end as aging_bucket,
       round(sum(grni_usd), 2) as grni_usd, sum(case when grni_usd > 0 then 1 else 0 end) as open_lines
from lines where grni_usd > 0
group by 1, 2, 3, 4, 5
