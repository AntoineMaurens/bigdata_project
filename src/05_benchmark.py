"""Étape 5 : mesures pour justifier les choix techniques.

- DuckDB sur le CSV brut vs DuckDB sur le Parquet silver, même requête (top 10 des hubs)
- tailles CSV vs Parquet sur S3
Les temps Spark sont affichés par 03_spark_pipeline.py.
"""

import statistics
import time

import duckdb

from common import PROCESSED_PREFIX, RAW_PREFIX, STORAGE, uri

RUNS = 5


def timed(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[float, list]:
    durations, result = [], None
    for _ in range(RUNS):
        start = time.perf_counter()
        result = con.execute(sql).fetchall()
        durations.append(time.perf_counter() - start)
    return statistics.median(durations), result


def main() -> None:
    con = duckdb.connect()
    if STORAGE != "local":
        con.sql("INSTALL httpfs; LOAD httpfs")
    con.sql("SET enable_object_cache = false")

    raw_routes = (f"read_csv('{uri(RAW_PREFIX, 'routes.dat')}', header=false, nullstr='\\N', "
                  "columns={'airline':'VARCHAR','airline_id':'VARCHAR','src':'VARCHAR','src_id':'VARCHAR',"
                  "'dst':'VARCHAR','dst_id':'VARCHAR','codeshare':'VARCHAR','stops':'INT','equipment':'VARCHAR'})")
    sql_csv = (f"SELECT src, count(DISTINCT dst) n FROM {raw_routes} WHERE src <> dst "
               "GROUP BY src ORDER BY n DESC LIMIT 10")
    silver = f"read_parquet('{uri(PROCESSED_PREFIX, 'silver/routes/*.parquet')}')"
    sql_parquet = (f"SELECT src_iata, count(DISTINCT dst_iata) n FROM {silver} "
                   "GROUP BY src_iata ORDER BY n DESC LIMIT 10")

    t_csv, r_csv = timed(con, sql_csv)
    t_parquet, r_parquet = timed(con, sql_parquet)
    print(f"DuckDB, CSV brut     : médiane {t_csv * 1000:7.1f} ms sur {RUNS} essais")
    print(f"DuckDB, Parquet silver: médiane {t_parquet * 1000:7.1f} ms sur {RUNS} essais")
    print("Top 3 CSV brut (non nettoyé) :", r_csv[:3])
    print("Top 3 Parquet silver         :", r_parquet[:3])

    sizes = con.execute(
        f"SELECT 'csv_raw' fmt, sum(size) FROM read_blob('{uri(RAW_PREFIX, '*.dat')}') "
        f"UNION ALL SELECT 'parquet_silver_4_tables', sum(size) FROM read_blob('{uri(PROCESSED_PREFIX, 'silver/*/*.parquet')}')"
    ).fetchall()
    for fmt, size in sizes:
        print(f"Taille {fmt:24s}: {size / 1e6:6.2f} Mo")


if __name__ == "__main__":
    main()
