"""Étape 4 : vérification indépendante d'un résultat.

Recalcule le nombre de destinations directes distinctes de quelques aéroports avec du Python pur
(module csv, sans Spark ni DuckDB), directement depuis le fichier raw, puis compare au gold
produit par Spark (lu avec DuckDB). Code, moteur et logique de jointure différents.
"""

import csv
import math
import os
import subprocess
import sys
import tempfile

import duckdb

from common import BUCKET, PROCESSED_PREFIX, RAW_PREFIX, STORAGE, uri

AIRPORTS_TO_CHECK = sys.argv[1:] or ["CDG", "ORY", "FRA", "AMS", "LHR"]


def fetch_raw(name: str, workdir: str) -> str:
    if STORAGE == "local":
        return uri(RAW_PREFIX, name)
    local = os.path.join(workdir, name)
    subprocess.run(["aws", "s3", "--profile", "default", "cp", f"s3://{BUCKET}/{RAW_PREFIX}/{name}", local],
                   check=True)
    return local


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        airports_path, routes_path = fetch_raw("airports.dat", tmp), fetch_raw("routes.dat", tmp)
        by_id, by_code = {}, {}
        with open(airports_path, encoding="utf-8", newline="") as f:
            for row in csv.reader(f):
                by_id[row[0]] = row
                if row[4] not in ("\\N", ""):
                    by_code[row[4]] = row

        def resolve(code: str, airport_id: str):
            return by_id.get(airport_id) or by_code.get(code)

        destinations: dict[str, set[str]] = {code: set() for code in AIRPORTS_TO_CHECK}
        long_haul: dict[str, set[str]] = {code: set() for code in AIRPORTS_TO_CHECK}
        with open(routes_path, encoding="utf-8", newline="") as f:
            for row in csv.reader(f):
                src, dst = resolve(row[2], row[3]), resolve(row[4], row[5])
                if src is None or dst is None or row[2] == row[4]:
                    continue
                if src[4] in destinations:
                    destinations[src[4]].add(dst[0])
                    lat1, lon1, lat2, lon2 = map(math.radians, map(float, (src[6], src[7], dst[6], dst[7])))
                    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
                    if 2 * 6371 * math.asin(math.sqrt(h)) > 3000:
                        long_haul[src[4]].add(dst[0])

    gold = duckdb.connect()
    if STORAGE != "local":
        gold.sql("LOAD httpfs")
    gold_path = uri(PROCESSED_PREFIX, "gold/hub_connectivity/*.parquet")
    codes = ", ".join(f"'{c}'" for c in AIRPORTS_TO_CHECK)
    rows = gold.execute(f"SELECT iata, n_destinations, pct_long_haul_destinations FROM read_parquet('{gold_path}') "
                    f"WHERE iata IN ({codes})").fetchall()
    gold_values = {r[0]: (r[1], r[2]) for r in rows}

    ok = True
    print(f"{'IATA':5s} {'gold (Spark)':>13s} {'Python pur':>11s} {'%LH gold':>9s} {'%LH Python':>11s}  statut")
    for code in AIRPORTS_TO_CHECK:
        expected = len(destinations[code])
        expected_lh = round(100 * len(long_haul[code]) / expected, 1) if expected else 0.0
        got, got_lh = gold_values.get(code, (None, None))
        status = "OK" if got == expected and got_lh == expected_lh else "ECART"
        ok &= status == "OK"
        print(f"{code:5s} {str(got):>13s} {expected:>11d} {str(got_lh):>9s} {expected_lh:>11.1f}  {status}")
    print("VERIFICATION REUSSIE" if ok else "VERIFICATION EN ECHEC")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
