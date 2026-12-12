-- Delivery performance by PO line: first receipt vs. promised date (3-day grace).
select p.po_id, p.po_line, p.supplier_id, p.region, p.category, p.order_date, p.promised_date, r.first_received,
       datediff(r.first_received, p.promised_date) as days_late,
       datediff(r.first_received, p.promised_date) <= 3 as on_time
from purchase_orders p
join (select po_id, po_line, min(received_date) as first_received from receipts group by po_id, po_line) r
  on r.po_id = p.po_id and r.po_line = p.po_line
