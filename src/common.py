"""Chemins et schémas partagés par les scripts Python du projet."""

import os

STORAGE = os.environ.get("STORAGE", "s3")
BUCKET = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE", "")
PROJECT_PREFIX = os.environ.get("PROJECT_PREFIX", "bigdata_project")
RAW_PREFIX = f"{PROJECT_PREFIX}/raw/openflights"
PROCESSED_PREFIX = f"{PROJECT_PREFIX}/processed"
LOCAL_ROOT = os.environ.get("LOCAL_ROOT", os.path.join(os.getcwd(), "data", "local_s3"))


def uri(prefix: str, name: str = "", engine: str = "duckdb") -> str:
    """URI d'un objet : s3:// pour DuckDB, s3a:// pour Spark, chemin local en mode test."""
    key = f"{prefix}/{name}" if name else prefix
    if STORAGE == "local":
        return os.path.join(LOCAL_ROOT, BUCKET, key)
    scheme = "s3a" if engine == "spark" else "s3"
    return f"{scheme}://{BUCKET}/{key}"


# Colonnes des fichiers OpenFlights (sans en-tête), d'après https://openflights.org/data
AIRPORT_COLS = [
    ("airport_id", "INTEGER"), ("name", "VARCHAR"), ("city", "VARCHAR"), ("country", "VARCHAR"),
    ("iata", "VARCHAR"), ("icao", "VARCHAR"), ("latitude", "DOUBLE"), ("longitude", "DOUBLE"),
    ("altitude_ft", "INTEGER"), ("utc_offset", "DOUBLE"), ("dst", "VARCHAR"), ("tz", "VARCHAR"),
    ("type", "VARCHAR"), ("source", "VARCHAR"),
]
ROUTE_COLS = [
    ("airline", "VARCHAR"), ("airline_id", "VARCHAR"), ("src_iata", "VARCHAR"),
    ("src_airport_id", "VARCHAR"), ("dst_iata", "VARCHAR"), ("dst_airport_id", "VARCHAR"),
    ("codeshare", "VARCHAR"), ("stops", "INTEGER"), ("equipment", "VARCHAR"),
]
AIRLINE_COLS = [
    ("airline_id", "INTEGER"), ("name", "VARCHAR"), ("alias", "VARCHAR"), ("iata", "VARCHAR"),
    ("icao", "VARCHAR"), ("callsign", "VARCHAR"), ("country", "VARCHAR"), ("active", "VARCHAR"),
]
COUNTRY_COLS = [("name", "VARCHAR"), ("iso_code", "VARCHAR"), ("dafif_code", "VARCHAR")]

# Pays retenus comme "Europe" pour la question : UE-27 + Royaume-Uni, Suisse, Norvège, Islande
EUROPE = [
    "Austria", "Belgium", "Bulgaria", "Croatia", "Cyprus", "Czech Republic", "Denmark", "Estonia",
    "Finland", "France", "Germany", "Greece", "Hungary", "Ireland", "Italy", "Latvia", "Lithuania",
    "Luxembourg", "Malta", "Netherlands", "Poland", "Portugal", "Romania", "Slovakia", "Slovenia",
    "Spain", "Sweden", "United Kingdom", "Switzerland", "Norway", "Iceland",
]
LONG_HAUL_KM = 3000
