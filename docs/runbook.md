# Trustworthy Data Platform: runbook

## Platform overview
<!-- access: all -->
Orders flow from the source database through Redpanda into the lakehouse. At the door, every record is checked against the data contract. Valid records go to Bronze. Records that break the contract go to the dead letter queue (DLQ) with the reason attached. Airflow then builds Silver and Gold from Bronze, and a dashboard shows Gold. Marquez records the lineage of every table and job.

## Data layers explained
<!-- access: all -->
Bronze holds raw orders that passed the contract. Silver holds cleaned orders: duplicates removed, city and status normalised, timestamps typed. Gold holds business-ready daily sales per city (orders, delivered orders, cancelled orders, revenue and average order value). Each layer is built in a staging table first and published only if its quality checks pass (write-audit-publish).

## Data contract: orders
<!-- access: all -->
The orders contract (version 1) requires order_id, customer_id, restaurant_id, city, amount, status, customer_email and created_at. The amount must be a number of at least 0. The status must be placed, delivered or cancelled. Unexpected extra fields are rejected. The data owner is data-team@example.com.

## Quality checks
<!-- access: all -->
Silver is audited for: has_rows, unique_order_id, no_null_keys, amount_in_range (every amount between 0 and 10000), valid_status, and row_count_not_dropping (at least 90 percent of the previously published row count). Gold is audited for: has_rows, reconciles_with_silver (total Gold orders equal Silver rows), revenue_not_negative and no_null_dimensions. If any check fails, nothing is published and the downstream steps do not run.

## What to do when amount_in_range fails
<!-- access: engineer -->
The failing check means some orders have an amount below 0 or above 10000, which the contract alone does not catch. The controller moves exactly those rows from Bronze into the quarantine table (lakehouse/quarantine/orders) and keeps every other order. Quarantined rows are never deleted, so they can be inspected later. Then the controller re-runs orders_pipeline. To investigate, look at the quarantine table for the _incident column and the amounts. Ask the producing team why the amounts were wrong before the same batch is sent again.

## What to do when records land in the DLQ
<!-- access: engineer -->
Check the top violation reasons in the dashboard or the DLQ table. The reason missing_field:amount together with unexpected_field:order_amount means an upstream team renamed the amount column to order_amount without telling us. Contact the producing team and ask them to restore the name or agree a new contract version. After the source is fixed, replay the rejected records with: python src/replay.py order_amount=amount. The replay re-checks every record and moves the valid ones into Bronze.

## How the controller responds to an incident
<!-- access: engineer -->
The controller watches orders_pipeline. When a run fails it finds the failed quality check, asks Marquez which datasets and jobs are downstream of the failure (the blast radius), and pauses only the Airflow pipelines that are affected. Unrelated pipelines such as restaurant_catalog keep running. It alerts the data owner, moves the bad rows to quarantine (or rolls Bronze back to the last good version if the bad rows cannot be isolated), re-runs the pipeline, and resumes the paused pipelines when the re-run succeeds. Every step is recorded in the incident events table with timings: detected, contained and recovered.

## Ownership and escalation
<!-- access: all -->
The data owner is data-team@example.com and receives every alert. The design targets of this project are to detect a failing quality check within about 10 seconds and to contain it within about 10 seconds. Full recovery includes re-processing all orders, so it takes from about 1.5 to 3.5 minutes depending on machine load. If automatic recovery fails, the pipelines stay paused and a human must act.

## Known limitations
<!-- access: all -->
The data in this project is synthetic. Quarantine only works for checks whose bad rows can be identified, and other failures fall back to rolling Bronze back, which also removes good rows ingested since the last good version. The manual response times in the comparison come from one run by the builder, so they are a best case.
