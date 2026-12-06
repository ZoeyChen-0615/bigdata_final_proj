"""Run the analytical Hive SQL queries (batch/queries.sql) and write results to docs/query_results.md."""
import os
import sys
import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from batch.common import APP_ROOT, DB, get_spark  # noqa: E402


def main():
    spark = get_spark("ecom-queries")
    spark.sql(f"USE {DB}")
    src = spark.sql("SHOW TABLES").collect()
    print("[hive] tables/views:", sorted(r["tableName"] for r in src))
    text = open(os.path.join(APP_ROOT, "batch", "queries.sql")).read()
    blocks = [b for b in text.split("-- name:") if b.strip()]
    out = [f"# Hive query results\n\nGenerated {datetime.datetime.utcnow().isoformat()}Z by `batch/run_queries.py` "
           f"against the persisted Hive metastore (database `{DB}`).\n"]
    for b in blocks:
        title, _, sql = b.partition("\n")
        pdf = spark.sql(sql.strip().rstrip(";")).toPandas()
        print(f"\n== {title.strip()} ==\n{pdf.to_string(index=False)}")
        out.append(f"## {title.strip()}\n\n```sql\n{sql.strip()}\n```\n\n```\n{pdf.to_string(index=False)}\n```\n")
    open(os.path.join(APP_ROOT, "docs", "query_results.md"), "w").write("\n".join(out))
    spark.stop()


if __name__ == "__main__":
    main()
