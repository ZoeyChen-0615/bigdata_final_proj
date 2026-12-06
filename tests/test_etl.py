"""Spark ETL tests on a tiny hand-computed dataset: no join fan-out, correct control totals, integrity handling."""
import csv
import os

import pytest

pyspark = pytest.importorskip("pyspark")
from batch.etl import build  # noqa: E402
from batch.common import get_spark  # noqa: E402


def w(path, header, rows):
    with open(path, "w", newline="") as f:
        cw = csv.writer(f)
        cw.writerow(header)
        cw.writerows(rows)


@pytest.fixture(scope="module")
def spark():
    s = get_spark("test-etl", hive=False, shuffle_partitions=2)
    yield s
    s.stop()


@pytest.fixture()
def data(tmp_path):
    d = str(tmp_path)
    w(f"{d}/olist_orders_dataset.csv", ["order_id", "customer_id", "order_status", "order_purchase_timestamp"],
      [("o1", "c1", "delivered", "2018-01-01 10:00:00"),   # 3 items x 2 payments (fan-out trap)
       ("o2", "c2", "canceled", "2018-01-02 10:00:00"),    # no items, no payment
       ("o3", "c3", "delivered", "2018-02-01 09:00:00")])  # 1 item, no payment
    w(f"{d}/olist_order_items_dataset.csv", ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
      [("o1", 1, "p1", "s1", 10.0, 1.0), ("o1", 2, "p1", "s1", 20.0, 2.0), ("o1", 3, "p2", "s1", 30.0, 3.0),
       ("o3", 1, "p2", "s1", 5.5, 0.5), ("ghost", 1, "p1", "s1", 99.0, 9.0)])  # orphan item
    w(f"{d}/olist_order_payments_dataset.csv", ["order_id", "payment_sequential", "payment_type", "payment_value"],
      [("o1", 1, "credit_card", 40.0), ("o1", 2, "voucher", 26.0)])
    w(f"{d}/olist_customers_dataset.csv", ["customer_id", "customer_unique_id", "customer_city", "customer_state"],
      [("c1", "u1", "x", "SP"), ("c2", "u1", "x", "SP"), ("c3", "u2", "y", "RJ")])  # u1 has two customer_ids
    w(f"{d}/olist_products_dataset.csv", ["product_id", "product_category_name"], [("p1", "brinquedos"), ("p2", "")])
    w(f"{d}/product_category_name_translation.csv", ["product_category_name", "product_category_name_english"], [("brinquedos", "toys")])
    return d


def test_no_fanout_and_control_totals(spark, data):
    _, dim_product, fo, _, _, dq = build(spark, data, "synthetic_fixture")
    rows = {r["order_id"]: r for r in fo.collect()}
    assert len(rows) == fo.count() == 3                       # one row per order
    assert rows["o1"]["item_amount"] == 60.0                  # not 120 (2 payments) and not 180
    assert rows["o1"]["freight_amount"] == 6.0 and rows["o1"]["item_count"] == 3
    assert rows["o1"]["payment_amount"] == 66.0 and rows["o1"]["payment_count"] == 2
    assert rows["o2"]["item_count"] == 0 and rows["o2"]["item_amount"] == 0.0
    assert rows["o3"]["payment_count"] == 0 and rows["o3"]["item_amount"] == 5.5
    assert dq["items_orphan_orders"] == 1                     # orphan detected, not silently joined
    cats = {r["product_id"]: r["category_name"] for r in dim_product.collect()}
    assert cats == {"p1": "toys", "p2": "unknown"}


def test_customer_unique_id_join(spark, data):
    from pyspark.sql import functions as F
    dim_customer, _, fo, _, _, _ = build(spark, data, "synthetic_fixture")
    per_person = fo.join(dim_customer, "customer_id").groupBy("customer_unique_id").agg(F.count("*").alias("n")).collect()
    assert {r["customer_unique_id"]: r["n"] for r in per_person} == {"u1": 2, "u2": 1}


def test_missing_column_fails_clearly(spark, tmp_path, data):
    w(f"{data}/olist_order_items_dataset.csv", ["order_id", "price"], [("o1", 1.0)])
    with pytest.raises(SystemExit) as e:
        build(spark, data, "x")
    assert "missing required columns" in str(e.value)
