"""Run the whole pipeline over ingested files and print the three answers.

    python src/ingest.py --volume-path /tmp/volume --contact "Name (email)"
    python scripts/verify_local.py /tmp/volume

Each answer is computed three ways and must match: the Gold SQL, the PySpark alternative,
and plain Python reading the raw files with no Spark at all.
"""

from __future__ import annotations

import csv
import json
import statistics
import sys
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from local_pipeline import ROOT_DIR, local_spark, run_pipeline

sys.path.insert(0, str(ROOT_DIR / "src" / "pipeline"))
from gold_pyspark import all_gold  # noqa: E402


def plain_python(root: Path) -> dict:
    state = json.loads((root / "state" / "ingestion_state.json").read_text())
    path = {r["file_name"]: root / r["volume_path"] for r in state if r["status"] == "active"}

    def tsv(name):
        with path[name].open(newline="") as handle:
            rows = csv.reader(handle, delimiter="\t", quoting=csv.QUOTE_NONE)
            header = [c.strip() for c in next(rows)]
            return [dict(zip(header, (c.strip() for c in row), strict=False)) for row in rows]

    population = {
        int(r["Year"]): int(r["Population"])
        for r in json.loads(path["population.json"].read_text())["data"]
    }
    values = {}
    for name in ("pr.data.0.Current", "pr.data.1.AllData"):
        for r in tsv(name):
            values[r["series_id"], int(r["year"]), r["period"]] = Decimal(r["value"])
    totals = defaultdict(Decimal)
    for (series, year, period), value in values.items():
        if period != "Q05":
            totals[series, year] += value
    best = {}
    for (series, year), total in sorted(totals.items()):
        if series not in best or total > best[series][1]:
            best[series] = (year, total)
    window = [population[y] for y in range(2013, 2019)]
    return {
        "q1": (statistics.mean(window), statistics.stdev(window), statistics.pstdev(window)),
        "q2": best,
        "q3": sorted(
            (year, value, population.get(year))
            for (series, year, period), value in values.items()
            if series == "PRS30006032" and period == "Q01"
        ),
        "series_without_quarters": sorted({k[0] for k in values} - set(best)),
    }


def main(volume_root: str) -> None:
    spark = local_spark()
    spark.sparkContext.setLogLevel("ERROR")
    report = run_pipeline(spark, volume_root)
    print("\nTables (rows, failed expectations)")
    for name, result in report.items():
        print(f"  {name:32} {result['rows']:>7}  {result['failed'] or ''}")

    print("\nSQL vs PySpark (rows that differ)")
    for name, frame in all_gold(spark.table).items():
        sql = spark.table(name)
        differences = sql.exceptAll(frame).count() + frame.exceptAll(sql).count()
        print(f"  {name}: {differences}")
        assert differences == 0

    expected = plain_python(Path(volume_root))
    q1 = spark.table("gold_population_stats").first()
    q2 = spark.table("gold_best_year_by_series")
    q3 = spark.table("gold_series_population").orderBy("year")
    got_q1 = (q1.mean_population, q1.stddev_sample, q1.stddev_population)
    assert all(abs(a - b) < 1e-4 for a, b in zip(got_q1, expected["q1"], strict=True))
    assert {r.series_id: (r.best_year, r.total_value) for r in q2.collect()} == expected["q2"]
    assert [(r.year, r.value, r.population) for r in q3.collect()] == expected["q3"]
    print("Plain Python over the raw files agrees with all three.")

    print(f"\nQ1  mean={q1.mean_population:,.4f}  stddev_sample={q1.stddev_sample:,.4f}")
    print(f"    stddev_population={q1.stddev_population:,.4f}  years={q1.year_count}")
    partial = q2.where("quarters_counted < 4").count()
    print(f"\nQ2  series={q2.count()}  best years with fewer than 4 quarters={partial}")
    print(f"    series with no quarterly rows: {expected['series_without_quarters']}")
    sample = ["PRS30006011", "PRS30006032", "PRS31006093", "PRS84006092", "PRS85006112"]
    for r in q2.where(q2.series_id.isin(sample)).orderBy("series_id").collect():
        print(
            f"    {r.series_id} | {r.best_year} | {r.total_value} | {r.quarters_counted}q | "
            f"{r.description} | {r.sector} | {r.measure} | {r.units}"
        )
    print("\nQ3")
    q3.show(100, truncate=False)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/volume")
