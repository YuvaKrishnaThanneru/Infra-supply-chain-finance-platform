-- Redshift tables for the gold layer, loaded from S3 parquet. Deployment template; not run from this repo.
-- Distribution and sort keys follow the main query patterns: finance filters by month and region,
-- and joins PO-line facts on (po_id, po_line).
create schema if not exists scf;

create table scf.fct_three_way_match (
    po_id varchar(16), po_line smallint, supplier_id varchar(8), region varchar(20), site varchar(28), category varchar(16),
    ordered_qty int, unit_price decimal(14,2), currency char(3), unit_price_usd decimal(14,2), order_date date, promised_date date,
    received_qty int, first_received date, invoiced_qty int, invoiced_usd decimal(16,2), max_price_deviation decimal(8,4), match_status varchar(32)
) distkey (po_id) compound sortkey (order_date, region);

create table scf.fct_grni_monthly (
    month_end date, region varchar(20), supplier_id varchar(8), category varchar(16), aging_bucket varchar(8), grni_usd decimal(18,2), open_lines int
) diststyle all sortkey (month_end);

create table scf.fct_capex_vs_plan (
    month char(7), region varchar(20), category varchar(16), planned_units int, planned_unit_price_usd decimal(14,2), plan_spend_usd decimal(18,2),
    actual_units int, actual_spend_usd decimal(18,2), volume_variance_usd decimal(18,2), price_variance_usd decimal(18,2)
) diststyle all compound sortkey (month, region);

create table scf.fct_capex_rate_quarterly (
    quarter char(7), category varchar(16), planned_units int, plan_rate_usd decimal(14,2), actual_units int, actual_rate_usd decimal(14,2),
    rate_variance_pct decimal(8,4), actual_spend_usd decimal(18,2), plan_spend_usd decimal(18,2), fx_effect_usd decimal(18,2), non_usd_share decimal(6,4)
) diststyle all sortkey (quarter);

create table scf.fct_depreciation_monthly (
    month char(7), region varchar(20), category varchar(16), depreciation_usd decimal(18,2), assets_depreciating int
) diststyle all sortkey (month);

create table scf.fct_supplier_delivery (
    po_id varchar(16), po_line smallint, supplier_id varchar(8), region varchar(20), category varchar(16), order_date date,
    promised_date date, first_received date, days_late int, on_time boolean
) distkey (supplier_id) sortkey (order_date);

create or replace procedure scf.load_gold_from_s3() as $$
begin
    truncate scf.fct_three_way_match;
    copy scf.fct_three_way_match from 's3://scf-lake-111122223333/gold/fct_three_way_match/' iam_role default format as parquet;
    truncate scf.fct_grni_monthly;
    copy scf.fct_grni_monthly from 's3://scf-lake-111122223333/gold/fct_grni_monthly/' iam_role default format as parquet;
    truncate scf.fct_capex_vs_plan;
    copy scf.fct_capex_vs_plan from 's3://scf-lake-111122223333/gold/fct_capex_vs_plan/' iam_role default format as parquet;
    truncate scf.fct_capex_rate_quarterly;
    copy scf.fct_capex_rate_quarterly from 's3://scf-lake-111122223333/gold/fct_capex_rate_quarterly/' iam_role default format as parquet;
    truncate scf.fct_depreciation_monthly;
    copy scf.fct_depreciation_monthly from 's3://scf-lake-111122223333/gold/fct_depreciation_monthly/' iam_role default format as parquet;
    truncate scf.fct_supplier_delivery;
    copy scf.fct_supplier_delivery from 's3://scf-lake-111122223333/gold/fct_supplier_delivery/' iam_role default format as parquet;
end;
$$ language plpgsql;
