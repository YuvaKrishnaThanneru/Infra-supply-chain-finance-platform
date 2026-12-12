# Query performance: GRNI accrual

The month-end GRNI accrual was the slowest gold model. Its first version joined every month end to every receipt and every invoice on a date range (`received_date <= month_end`). Spark can't hash a range condition, so it chose a **BroadcastNestedLoopJoin**, whose work grows with months x rows.

The tuned version rolls receipts and invoices up to one row per PO line per month, gives each line a month spine starting at its first receipt, and computes running totals with window functions. Every join is now an equi-join on `(po_id, po_line, month)`.

Measured locally (Spark `local[2]`, best of 3 runs to a no-op sink). The scale-up run replicates the simulated POs, receipts and invoices.

| Volume | Receipts | v1 range join | v2 spine + window | Speed-up | Same result |
|---|---|---|---|---|---|
| 1x | 53,878 | 1.6s | 1.0s | 1.7x | yes |
| 5x | 269,390 | 7.3s | 2.7s | 2.8x | yes |
| 10x | 538,780 | 16.5s | 6.0s | 2.8x | yes |

Join strategies Spark chose at each volume:

- 1x: v1 BroadcastHashJoin, BroadcastNestedLoopJoin; v2 BroadcastHashJoin
- 5x: v1 BroadcastHashJoin, BroadcastNestedLoopJoin; v2 BroadcastHashJoin, SortMergeJoin
- 10x: v1 BroadcastNestedLoopJoin, SortMergeJoin; v2 SortMergeJoin

In Redshift, `fct_grni_monthly` is small after aggregation, so it is copied to every node (`diststyle all`) and sorted on `month_end`, so month-end filters skip blocks (see `infra/redshift_ddl.sql`).
