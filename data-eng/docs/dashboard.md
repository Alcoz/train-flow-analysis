# Dashboard

The indicators and the delay predictions are shared in one **Looker Studio** report on **BigQuery**. Each page has one audience. BigQuery builds nothing: it reads the Gold Parquet files through external tables ([`create_gold_external_tables.sql`](../bigquery/create_gold_external_tables.sql)) and the views built on them ([`create_weekly_views.sql`](../bigquery/create_weekly_views.sql)).

Statuses, as in [business_rules.md](business_rules.md):

- ✅ **Implemented**: built in the report.
- 🟡 **Validated**: decided, not built yet.
- ❓ **Open**: to be decided.

## Pages

| # | Page | Audience | Source | Status |
| --- | --- | --- | --- | --- |
| 1 | Punctuality | Business | `gold.weekly_network`, `gold.weekly_route` | 🟡 |
| 2 | Alerts | Business | `gold.weekly_alert_categories`, `gold.weekly_incident_reasons`, `gold.weekly_works_routes` | 🟡 |
| 3 | Predictions of the day | Traveller | Predictions, `gold.dim_trips`, `gold.dim_routes` | 🟡 |
| 4 | Model reliability | Technical | — | ❓ |

## 1. Punctuality

Indicators 1 to 4 of [business_rules.md](business_rules.md#2-indicators), per ISO week. Rates are ratios of the weekly sums of the view, computed in the report.

## 2. Alerts

Indicators 5 to 7 of [business_rules.md](business_rules.md#2-indicators). Indicator 5 is a **bar chart**, not a pie chart: a train affected by two categories counts in both.

## 3. Predictions of the day

Trains of the day predicted by the champion (see [delay_prediction](../../delay_prediction/README.md)), one row per train.

| Field | Source |
| --- | --- |
| Train number | `train_number` of the predictions |
| Line | `dim_routes` |
| Origin stop and departure time | `dim_trips.origin_stop_name`, `dim_trips.departure_time` |
| Destination stop and arrival time | `dim_trips.destination_stop_name`, `dim_trips.arrival_time` |
| Prediction | `prediction`: late (5 minutes or more at the terminus) or on time |
| Late probability | `late_probability`, shown only for the trains predicted late |

Filter: line.

The prediction is the model's own classification, with the threshold of its best F1 score: the report adds no levels on top of it. The late probability only qualifies a train predicted late.

Predictions are read from the external table `gold.ml_delay_predictions`. Still to build: the view joining it to `dim_trips` and `dim_routes`.

## 4. Model reliability

❓ To be decided.
