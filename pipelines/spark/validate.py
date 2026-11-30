"""Validate stage of DP1-DP3 (the data pipelines from source to features): Great Expectations (GE) on Spark
DataFrames, one suite per pipeline.

Each check of an incremental table reads only the slice the run wrote (the exports of business day ds, the labels as
of ds, the features of day ds), so its cost does not grow with the table. bronze.raw_card_authorizations, an append
table, is the exception: it is checked in full. A run can load more than one day: two versions published in one
scheduler loop share a run, and DP1 unpaused after missed days loads every export since the last one. So the day
slices cover every business day after the suite's last passed check, up to ds. If the day before passed, the slice
is ds alone. Results go to
  s3a://lakehouse/_validation/<suite>/ds=<ds>/results.json
and the job always exits 0 when the checks ran: the Airflow task after it publishes the results (to S3 and
DataHub) and then fails the run if any expectation failed, so the reason is recorded before the pipeline stops.

GE 0.18 legacy API (`SparkDFDataset`, the same expect_* calls as `ge.from_pandas`), run with the
driver Python of /opt/venvs/ge in the Airflow image.

Usage (inside Airflow; by hand from the scheduler container):
  spark-submit --conf spark.pyspark.driver.python=/opt/venvs/ge/bin/python /opt/jobs/validate.py --suite dp1 --ds 2026-10-15
  ... validate.py --suite dp1 --ds 2026-10-15 --txn-root s3a://bronze/dp1_20261015   # the export on a lakeFS branch
"""
import argparse
import datetime as dt
import json

from great_expectations.dataset import SparkDFDataset
from pyspark.sql import SparkSession

OUT = "s3a://lakehouse/_validation"
TXN_ROOT = None   # --txn-root: read bronze.raw_transactions from this lakeFS branch instead of main (DP1 before merging)
RAW_TXN = ["transaction_id", "card_id", "merchant_id", "terminal_id", "txn_ts", "txn_city", "amount_vnd", "currency",
           "channel", "status", "created_ts", "auth_method", "three_ds_version", "export_date", "_ingested_at", "_source"]


def table(spark, name: str):
    """The table to check: the export from the run's lakeFS branch when --txn-root is given, else the metastore table."""
    if TXN_ROOT and name == "bronze.raw_transactions":
        return spark.read.format("delta").load(f"{TXN_ROOT}/raw_transactions")
    return spark.table(name)


def units(spark, _p):
    """The 34 provincial-level units, from the mapping table the source delivered."""
    return sorted(r[0] for r in table(spark, "bronze.raw_ref_province_mapping").select("new_unit_name").distinct().collect())


# The day slices: business day D is exported into export_date D + 1, and its features carry the timestamp D + 1.
EXPORTS = "export_date > '{after_next}' AND export_date <= '{next_ds}'"
FEATURE_DAYS = "to_date(event_timestamp) > date_add('{after}', 1) AND to_date(event_timestamp) <= date_add('{ds}', 1)"


def distinct_ids(spark, p):
    """Unique transaction ids in the bronze slice: what silver must hold after dedup."""
    return (table(spark, "bronze.raw_transactions").where(EXPORTS.format(**p))
            .select("transaction_id").distinct().count())


def not_null(*cols):
    """One not-null expectation per column."""
    return [("expect_column_values_to_not_be_null", {"column": c}) for c in cols]


# suite -> [(table, filter or None, [(expectation, kwargs)])]; a kwarg value may be a function of (spark, params).
SUITES = {
    "dp1": [
        ("bronze.raw_transactions", EXPORTS, [
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
            *[("expect_column_to_exist", {"column": c}) for c in RAW_TXN],
            *not_null("transaction_id", "card_id", "merchant_id", "txn_ts", "amount_vnd", "created_ts"),
            # synthetic tokens only: a real card number (digits) must never reach the lake
            ("expect_column_values_to_match_regex", {"column": "card_id", "regex": r"^card_[0-9a-f]{8}$"}),
        ]),
        ("bronze.raw_customers", None, [("expect_table_row_count_to_be_between", {"min_value": 1}),
                                        *not_null("customer_id", "city", "updated_ts")]),
        ("bronze.raw_cards", None, [("expect_table_row_count_to_be_between", {"min_value": 1}),
                                    ("expect_column_values_to_be_unique", {"column": "card_id"}), *not_null("account_id")]),
        ("bronze.raw_accounts", None, [("expect_column_values_to_be_unique", {"column": "account_id"}),
                                       *not_null("customer_id")]),
        ("bronze.raw_merchants", None, [("expect_column_values_to_be_unique", {"column": "merchant_id"}),
                                        *not_null("mcc", "country")]),
        ("bronze.raw_disputes", None, [("expect_column_values_to_be_unique", {"column": "dispute_id"}),
                                       *not_null("transaction_id", "reported_ts")]),
        ("bronze.raw_ref_province_mapping", None, [
            ("expect_table_row_count_to_equal", {"value": 63}),     # the 63 provinces before 2025-07-01
            ("expect_column_unique_value_count_to_be_between", {"column": "new_unit_name", "min_value": 34, "max_value": 34}),
        ]),
        ("bronze.raw_card_authorizations", None, [*not_null("auth_id", "card_id", "auth_ts", "received_ts")]),
    ],
    "dp2_silver": [
        ("silver.stg_transactions", EXPORTS, [
            ("expect_table_row_count_to_equal", {"value": distinct_ids}),   # dedup kept one row per id, lost none
            ("expect_column_values_to_be_unique", {"column": "transaction_id"}),
            ("expect_column_values_to_be_between", {"column": "amount_vnd", "min_value": 1}),
            ("expect_column_values_to_be_in_set", {"column": "channel", "value_set": ["pos", "ecom", "atm"]}),
            ("expect_column_values_to_be_in_set", {"column": "currency", "value_set": ["VND", "USD"]}),
            ("expect_column_values_to_be_in_set", {"column": "status", "value_set": ["settled", "reversed"]}),
            ("expect_column_values_to_be_in_set", {"column": "txn_unit", "value_set": units}),
            *not_null("auth_method", "txn_date", "txn_city_raw"),
        ]),
        ("silver.stg_customers", None, [("expect_column_values_to_be_in_set", {"column": "customer_unit", "value_set": units}),
                                        *not_null("customer_id", "updated_ts")]),
    ],
    "dp2_gold": [
        ("gold.fact_transaction", EXPORTS, [
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
            ("expect_column_values_to_be_unique", {"column": "transaction_id"}),
            *not_null("customer_sk", "date_key", "card_id", "merchant_id", "txn_unit"),
            ("expect_column_values_to_be_between", {"column": "amount_vnd", "min_value": 1}),
        ]),
        ("gold.dim_customer", None, [("expect_column_values_to_be_unique", {"column": "customer_sk"}),
                                     ("expect_column_values_to_be_in_set", {"column": "is_current", "value_set": [True, False]}),
                                     *not_null("valid_from_ts", "valid_to_ts")]),
        ("gold.label_transaction", "label_as_of = '{ds}'", [
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
            ("expect_column_values_to_be_unique", {"column": "transaction_id"}),
            ("expect_column_values_to_be_in_set", {"column": "is_fraud", "value_set": [True, False]}),
            *not_null("event_timestamp", "customer_id"),
        ]),
    ],
    "dp3": [
        ("gold.feat_card_txn_stats_daily", FEATURE_DAYS, [   # rows of activity on the days checked
            ("expect_table_row_count_to_be_between", {"min_value": 1}),
            ("expect_compound_columns_to_be_unique", {"column_list": ["card_id", "event_timestamp"]}),   # one per card and day
            *not_null("card_id", "event_timestamp", "created", "txn_count_30d", "dispute_count_180d"),
            ("expect_column_values_to_be_between", {"column": "txn_count_30d", "min_value": 0}),
            ("expect_column_values_to_be_between", {"column": "distinct_merchants_30d", "min_value": 0}),
            ("expect_column_values_to_be_between", {"column": "ecom_ratio_90d", "min_value": 0, "max_value": 1}),
            ("expect_column_values_to_be_between", {"column": "foreign_txn_ratio_90d", "min_value": 0, "max_value": 1}),
            ("expect_column_values_to_be_between", {"column": "std_amount_90d", "min_value": 0}),
            ("expect_column_values_to_be_between", {"column": "dispute_count_180d", "min_value": 0}),
        ]),
    ],
}


def last_passed(spark: SparkSession, suite: str, ds: dt.date) -> dt.date | None:
    """Newest business day before ds whose check of this suite passed (its results.json), or None."""
    root = spark._jvm.org.apache.hadoop.fs.Path(f"{OUT}/{suite}")
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(root):
        return None
    days = sorted((n[3:] for n in (s.getPath().getName() for s in fs.listStatus(root)) if n.startswith("ds=")
                   and n[3:] < ds.isoformat()), reverse=True)
    for day in days:   # a failed day's slice is still unchecked (DP1 loads it again: it never reached main)
        path = f"{OUT}/{suite}/ds={day}/results.json"
        if (fs.exists(spark._jvm.org.apache.hadoop.fs.Path(path))
                and json.loads(spark.read.text(path, wholetext=True).first()[0])["success"]):
            return dt.date.fromisoformat(day)
    return None


def run(spark: SparkSession, suite: str, ds: dt.date, after: dt.date | None = None) -> dict:
    """Run every check of the suite on the business days after `after` up to ds (default: ds alone); one result row
    per expectation."""
    after = after or ds - dt.timedelta(days=1)
    p = {"ds": ds.isoformat(), "next_ds": (ds + dt.timedelta(days=1)).isoformat(),
         "after": after.isoformat(), "after_next": (after + dt.timedelta(days=1)).isoformat()}
    print(f"{suite}: business days {(after + dt.timedelta(days=1)).isoformat()} to {p['ds']}")
    rows = []
    for table_name, where, expectations in SUITES[suite]:
        df = table(spark, table_name)
        df = df.where(where.format(**p)) if where else df
        gdf = SparkDFDataset(df)
        for expectation, kwargs in expectations:
            kwargs = {k: v(spark, p) if callable(v) else v for k, v in kwargs.items()}
            r = getattr(gdf, expectation)(**kwargs).to_json_dict()
            res = r.get("result", {})
            rows.append({"table": table_name, "filter": where.format(**p) if where else None, "expectation": expectation,
                         "kwargs": kwargs, "success": r["success"], "observed_value": res.get("observed_value"),
                         "element_count": res.get("element_count"), "unexpected_count": res.get("unexpected_count")})
            print(f"{'ok  ' if r['success'] else 'FAIL'} {table_name} {expectation} {json.dumps(kwargs, default=str)[:90]}")
    return {"suite": suite, "ds": p["ds"], "checked_after": p["after"], "success": all(r["success"] for r in rows),
            "results": rows}


def write_text(spark: SparkSession, path: str, text: str) -> None:
    """Write one small file through the Hadoop S3A client the session already has."""
    jpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    out = jpath.getFileSystem(spark._jsc.hadoopConfiguration()).create(jpath, True)
    out.write(bytearray(text.encode()))
    out.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--suite", choices=SUITES, required=True)
    ap.add_argument("--ds", type=dt.date.fromisoformat, required=True, help="business date of the run (Airflow ds)")
    ap.add_argument("--txn-root", help="lakeFS branch to read bronze.raw_transactions from, s3a://bronze/<branch> (DP1)")
    args = ap.parse_args()
    TXN_ROOT = args.txn_root.rstrip("/") if args.txn_root else None

    spark = SparkSession.builder.appName(f"validate_{args.suite}").getOrCreate()
    report = run(spark, args.suite, args.ds, last_passed(spark, args.suite, args.ds))
    path = f"{OUT}/{args.suite}/ds={args.ds}/results.json"
    write_text(spark, path, json.dumps(report, default=str, indent=1))
    failed = sum(not r["success"] for r in report["results"])
    print(f"{args.suite} {args.ds}: {len(report['results']) - failed}/{len(report['results'])} expectations passed -> {path}")
    spark.stop()
