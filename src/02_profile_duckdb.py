"""Étape 2 : profilage de la couche raw avec DuckDB, directement sur S3.

Compte les problèmes de qualité des données (lignes concernées) avant tout nettoyage
et écrit le rapport dans processed/quality/dq_raw_report.csv.
Sur Onyxia, DuckDB lit S3 grâce au secret persistant `s3_onyxia_connection`.
"""

import time

import duckdb

from common import AIRLINE_COLS, AIRPORT_COLS, RAW_PREFIX, PROCESSED_PREFIX, ROUTE_COLS, STORAGE, uri


def read_csv_sql(name: str, cols: list[tuple[str, str]]) -> str:
    columns = ", ".join(f"'{c}': '{t}'" for c, t in cols)
    return (
        f"read_csv('{uri(RAW_PREFIX, name)}', header=false, columns={{{columns}}}, "
        "nullstr='\\N', quote='\"', escape='\"', auto_detect=false)"
    )


def main() -> None:
    start = time.perf_counter()
    con = duckdb.connect()
    if STORAGE != "local":
        con.sql("INSTALL httpfs; LOAD httpfs")
    con.sql(f"CREATE VIEW airports AS SELECT * FROM {read_csv_sql('airports.dat', AIRPORT_COLS)}")
    con.sql(f"CREATE VIEW routes AS SELECT * FROM {read_csv_sql('routes.dat', ROUTE_COLS)}")
    con.sql(f"CREATE VIEW airlines AS SELECT * FROM {read_csv_sql('airlines.dat', AIRLINE_COLS)}")

    checks = {
        # Volumétrie
        "airports_rows": "SELECT count(*) FROM airports",
        "routes_rows": "SELECT count(*) FROM routes",
        "airlines_rows": "SELECT count(*) FROM airlines",
        # Aéroports
        "airports_iata_null": "SELECT count(*) FROM airports WHERE iata IS NULL OR iata = ''",
        "airports_tz_null": "SELECT count(*) FROM airports WHERE tz IS NULL",
        "airports_dst_null": "SELECT count(*) FROM airports WHERE dst IS NULL",
        "airports_iata_duplicated": "SELECT count(*) FROM (SELECT iata FROM airports WHERE iata IS NOT NULL "
                                    "GROUP BY iata HAVING count(*) > 1)",
        # Routes
        "routes_src_id_null": "SELECT count(*) FROM routes WHERE src_airport_id IS NULL",
        "routes_dst_id_null": "SELECT count(*) FROM routes WHERE dst_airport_id IS NULL",
        "routes_src_id_unknown": "SELECT count(*) FROM routes r WHERE src_airport_id IS NOT NULL AND NOT EXISTS "
                                 "(SELECT 1 FROM airports a WHERE a.airport_id = TRY_CAST(r.src_airport_id AS INT))",
        "routes_dst_id_unknown": "SELECT count(*) FROM routes r WHERE dst_airport_id IS NOT NULL AND NOT EXISTS "
                                 "(SELECT 1 FROM airports a WHERE a.airport_id = TRY_CAST(r.dst_airport_id AS INT))",
        "routes_src_unresolvable": "SELECT count(*) FROM routes r WHERE NOT EXISTS (SELECT 1 FROM airports a "
                                   "WHERE a.airport_id = TRY_CAST(r.src_airport_id AS INT) OR a.iata = r.src_iata)",
        "routes_dst_unresolvable": "SELECT count(*) FROM routes r WHERE NOT EXISTS (SELECT 1 FROM airports a "
                                   "WHERE a.airport_id = TRY_CAST(r.dst_airport_id AS INT) OR a.iata = r.dst_iata)",
        "routes_airline_id_null": "SELECT count(*) FROM routes WHERE airline_id IS NULL",
        "routes_with_stops": "SELECT count(*) FROM routes WHERE stops > 0",
        "routes_self_loop": "SELECT count(*) FROM routes WHERE src_iata = dst_iata",
        "routes_codeshare": "SELECT count(*) FROM routes WHERE codeshare = 'Y'",
        "routes_equipment_null": "SELECT count(*) FROM routes WHERE equipment IS NULL OR trim(equipment) = ''",
        "routes_equipment_trailing_cr": "SELECT count(*) FROM routes WHERE equipment LIKE '%' || chr(13)",
        "routes_exact_duplicates": "SELECT count(*) - count(DISTINCT (airline, src_iata, dst_iata, codeshare, "
                                   "stops, equipment)) FROM routes",
        # Compagnies
        "airlines_placeholder_ids": "SELECT count(*) FROM airlines WHERE airline_id < 1 OR name = 'Unknown'",
        "airlines_active_bad_case": "SELECT count(*) FROM airlines WHERE active NOT IN ('Y', 'N')",
    }
    rows = []
    for name, sql in checks.items():
        value = con.execute(sql).fetchone()[0]
        rows.append((name, value))
        print(f"{name:32s} {value:>8}")

    con.sql("CREATE TABLE dq AS SELECT * FROM (VALUES " +
            ", ".join(f"('{n}', {v})" for n, v in rows) + ") t(check_name, affected_rows)")
    out = uri(PROCESSED_PREFIX, "quality/dq_raw_report.csv")
    if STORAGE == "local":
        import os
        os.makedirs(os.path.dirname(out), exist_ok=True)
    con.sql(f"COPY dq TO '{out}' (HEADER, DELIMITER ',')")
    print(f"Rapport écrit dans {out}")

    print("\nExemples réels de routes dont l'aéroport n'a pas d'identifiant (\\N) :")
    con.sql("SELECT * FROM routes WHERE src_airport_id IS NULL LIMIT 3").show()
    print("Exemples de routes vers un aéroport absent du référentiel :")
    con.sql("SELECT * FROM routes r WHERE NOT EXISTS (SELECT 1 FROM airports a "
            "WHERE a.airport_id = TRY_CAST(r.dst_airport_id AS INT) OR a.iata = r.dst_iata) LIMIT 3").show()
    print(f"Durée DuckDB profilage : {time.perf_counter() - start:.2f} s")


if __name__ == "__main__":
    main()
