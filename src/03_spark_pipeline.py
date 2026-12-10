"""Étape 3 : pipeline PySpark raw -> silver -> gold (architecture médaillon).

- silver : schéma explicite, nettoyage, résolution des aéroports, distance, quarantaine des rejets
- gold   : connectivité des hubs européens et synthèse par pays
Écrit en Parquet sur S3 et, si WITH_ICEBERG=1, en tables Iceberg (catalogue hadoop, sans serveur).
"""

import os
import re
import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

from common import (
    AIRLINE_COLS, AIRPORT_COLS, EUROPE, LONG_HAUL_KM, PROCESSED_PREFIX, RAW_PREFIX, ROUTE_COLS, STORAGE, uri,
)

WITH_ICEBERG = os.environ.get("WITH_ICEBERG", "1") == "1"
ICEBERG_PACKAGE = os.environ.get("ICEBERG_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0")


def jars_dir() -> str:
    """Dossier des jars réellement utilisés : SPARK_HOME de l'image Onyxia, sinon celui du paquet pyspark."""
    import pyspark
    return os.path.join(os.environ.get("SPARK_HOME") or os.path.dirname(pyspark.__file__), "jars")


def extra_packages() -> list[str]:
    """Ajoute hadoop-aws (connecteur S3A) s'il manque, à la version du client Hadoop présent."""
    packages = [ICEBERG_PACKAGE] if WITH_ICEBERG else []
    if STORAGE != "local":
        jars = os.listdir(jars_dir()) if os.path.isdir(jars_dir()) else []
        if not any(j.startswith("hadoop-aws") for j in jars):
            versions = [m.group(1) for j in jars if (m := re.match(r"hadoop-client-api-([\d.]+)\.jar", j))]
            packages.append(f"org.apache.hadoop:hadoop-aws:{versions[0] if versions else '3.4.2'}")
    return packages


def build_spark() -> SparkSession:
    builder = SparkSession.builder.appName("bigdata-project-openflights").master("local[*]")
    builder = builder.config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8")
    # Mémoire du driver bornée : le pod Onyxia a une limite de ~2 Go partagée avec VS Code
    builder = builder.config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "512m"))
    if extra_packages():
        builder = builder.config("spark.jars.packages", ",".join(extra_packages()))
    if STORAGE != "local":
        # Même configuration S3A que le lab PySpark silver (identifiants STS temporaires d'Onyxia)
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint",
                           os.environ.get("S3_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    if WITH_ICEBERG:
        builder = (
            builder.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.proj", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.proj.type", "hadoop")
            .config("spark.sql.catalog.proj.warehouse", uri(PROCESSED_PREFIX, "iceberg", engine="spark"))
        )
    return builder.getOrCreate()


def read_raw(spark: SparkSession, name: str, cols: list[tuple[str, str]]) -> DataFrame:
    """Lecture de la couche raw : tout en texte, puis typage explicite (pas d'inferSchema)."""
    schema = StructType([StructField(c, StringType(), True) for c, _ in cols])
    df = spark.read.csv(uri(RAW_PREFIX, name, engine="spark"), schema=schema, header=False,
                        nullValue="\\N", quote='"', escape='"', mode="PERMISSIVE")
    for c, t in cols:
        df = df.withColumn(c, F.trim(F.col(c)))  # retire aussi le \r final des lignes CRLF
        df = df.withColumn(c, F.when(F.col(c) == "", None).otherwise(F.col(c)))
        if t != "VARCHAR":
            spark_type = {"INTEGER": "int", "DOUBLE": "double"}[t]
            df = df.withColumn(c, F.col(c).cast(spark_type))
    return df


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return F.lit(2 * r) * F.asin(F.sqrt(a))


def build_silver(spark: SparkSession) -> dict[str, DataFrame]:
    airports_raw = read_raw(spark, "airports.dat", AIRPORT_COLS)
    routes_raw = read_raw(spark, "routes.dat", ROUTE_COLS)
    airlines_raw = read_raw(spark, "airlines.dat", AIRLINE_COLS)

    airports = (
        airports_raw.filter(F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180))
        .withColumn("is_europe", F.col("country").isin(EUROPE))
        .dropDuplicates(["airport_id"])
    )
    airlines = (
        airlines_raw.filter(F.col("airline_id") >= 1)                 # -1 "Unknown" = valeur sentinelle
        .withColumn("active", F.upper(F.col("active")))               # une ligne a "n" au lieu de "N"
    )

    # Résolution d'un aéroport : par identifiant, sinon par code IATA (ids \N ou inconnus du référentiel)
    ap = airports.select("airport_id", "iata", "name", "city", "country", "latitude", "longitude", "is_europe")
    by_id = ap.select(*[F.col(c).alias(f"id_{c}") for c in ap.columns])
    by_code = ap.filter(F.col("iata").isNotNull()).select(*[F.col(c).alias(f"cd_{c}") for c in ap.columns])

    routes = routes_raw.withColumn("route_row", F.monotonically_increasing_id())
    for side in ("src", "dst"):
        routes = (
            routes.withColumn(f"{side}_id_int", F.col(f"{side}_airport_id").cast("int"))
            .join(F.broadcast(by_id), F.col(f"{side}_id_int") == F.col("id_airport_id"), "left")
            .join(F.broadcast(by_code), F.col(f"{side}_iata") == F.col("cd_iata"), "left")
        )
        for c in ap.columns:
            routes = routes.withColumn(f"{side}_{c}_res", F.coalesce(F.col(f"id_{c}"), F.col(f"cd_{c}")))
        routes = routes.withColumn(
            f"{side}_resolution",
            F.when(F.col("id_airport_id").isNotNull(), "id")
            .when(F.col("cd_airport_id").isNotNull(), "iata_fallback")
            .otherwise("unresolved"),
        ).drop(*[f"id_{c}" for c in ap.columns], *[f"cd_{c}" for c in ap.columns])

    routes = routes.withColumn(
        "reject_reason",
        F.when(F.col("src_resolution") == "unresolved", "unknown_source_airport")
        .when(F.col("dst_resolution") == "unresolved", "unknown_destination_airport")
        .when(F.col("src_iata") == F.col("dst_iata"), "self_loop"),
    )
    quarantine = routes.filter(F.col("reject_reason").isNotNull()).select(*[c for c, _ in ROUTE_COLS], "reject_reason")

    silver_routes = (
        routes.filter(F.col("reject_reason").isNull())
        .select(
            "airline", F.col("airline_id").cast("int").alias("airline_id"),
            F.col("src_airport_id_res").alias("src_airport_id"), F.col("src_iata_res").alias("src_iata"),
            F.col("src_country_res").alias("src_country"), F.col("src_is_europe_res").alias("src_is_europe"),
            F.col("dst_airport_id_res").alias("dst_airport_id"), F.col("dst_iata_res").alias("dst_iata"),
            F.col("dst_country_res").alias("dst_country"),
            F.coalesce(F.col("codeshare") == "Y", F.lit(False)).alias("is_codeshare"), "stops", "equipment",
            haversine_km(F.col("src_latitude_res"), F.col("src_longitude_res"),
                         F.col("dst_latitude_res"), F.col("dst_longitude_res")).alias("distance_km"),
            "src_resolution", "dst_resolution",
        )
        .withColumn("is_domestic", F.col("src_country") == F.col("dst_country"))
        .dropDuplicates(["airline", "src_iata", "dst_iata", "is_codeshare", "stops", "equipment"])
    )
    return {"airports": airports, "airlines": airlines, "routes": silver_routes, "routes_quarantine": quarantine}


def build_gold(silver: dict[str, DataFrame]) -> dict[str, DataFrame]:
    routes = silver["routes"].filter(F.col("src_is_europe"))
    airports = silver["airports"]

    # Une destination = une paire (origine, destination) distincte, quelle que soit la compagnie
    pairs = routes.groupBy("src_airport_id", "dst_airport_id").agg(
        F.first("dst_country").alias("dst_country"), F.first("distance_km").alias("distance_km"),
        F.first("is_domestic").alias("is_domestic"),
    )
    pair_stats = pairs.groupBy("src_airport_id").agg(
        F.count("*").alias("n_destinations"),
        F.countDistinct("dst_country").alias("n_destination_countries"),
        F.round(F.avg(F.col("is_domestic").cast("int")) * 100, 1).alias("pct_domestic_destinations"),
        F.round(F.avg((F.col("distance_km") > LONG_HAUL_KM).cast("int")) * 100, 1).alias("pct_long_haul_destinations"),
        F.round(F.avg("distance_km"), 0).alias("avg_distance_km"),
    )
    route_stats = routes.groupBy("src_airport_id").agg(
        F.count("*").alias("n_airline_routes"),
        F.sum((~F.col("is_codeshare")).cast("int")).alias("n_operated_routes"),
        F.countDistinct("airline").alias("n_airlines"),
    )
    hubs = (
        pair_stats.join(route_stats, "src_airport_id")
        .join(airports.select(F.col("airport_id").alias("src_airport_id"), "iata", "name", "city", "country"),
              "src_airport_id")
        .withColumn("rank_europe", F.rank().over(Window.orderBy(F.desc("n_destinations"), F.desc("n_airlines"))))
        .withColumn("rank_country", F.rank().over(
            Window.partitionBy("country").orderBy(F.desc("n_destinations"), F.desc("n_airlines"))))
        .select("rank_europe", "rank_country", "iata", "name", "city", "country", "n_destinations",
                "n_destination_countries", "n_airlines", "n_airline_routes", "n_operated_routes",
                "pct_domestic_destinations", "pct_long_haul_destinations", "avg_distance_km")
    )
    countries = (
        hubs.groupBy("country").agg(
            F.count("*").alias("n_airports_with_departures"),
            F.sum("n_destinations").alias("n_routes_pairs"),
            F.max(F.struct("n_destinations", "iata")).getField("iata").alias("top_hub"),
            F.max("n_destinations").alias("top_hub_destinations"),
        )
        .withColumn("top_hub_share_pct", F.round(F.col("top_hub_destinations") / F.col("n_routes_pairs") * 100, 1))
        .orderBy(F.desc("n_routes_pairs"))
    )
    return {"hub_connectivity": hubs.orderBy("rank_europe"), "country_concentration": countries}


def main() -> None:
    t0 = time.perf_counter()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}, master={spark.sparkContext.master}, appId={spark.sparkContext.applicationId}")

    silver = build_silver(spark)
    for name, df in silver.items():
        df.write.mode("overwrite").parquet(uri(PROCESSED_PREFIX, f"silver/{name}", engine="spark"))
    silver = {n: spark.read.parquet(uri(PROCESSED_PREFIX, f"silver/{n}", engine="spark")) for n in silver}
    for name, df in silver.items():
        print(f"silver/{name:20s} {df.count():>7} lignes")
    print("Rejets par motif :")
    silver["routes_quarantine"].groupBy("reject_reason").count().orderBy("reject_reason").show(truncate=False)
    print("Aéroports résolus par code IATA (identifiant absent ou inconnu) :")
    silver["routes"].groupBy("src_resolution", "dst_resolution").count().orderBy(F.desc("count")).show()

    gold = build_gold(silver)
    if os.environ.get("SHOW_PLAN"):
        gold["hub_connectivity"].explain(mode="formatted")
    for name, df in gold.items():
        df.write.mode("overwrite").parquet(uri(PROCESSED_PREFIX, f"gold/{name}", engine="spark"))
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(
            uri(PROCESSED_PREFIX, f"gold_csv/{name}", engine="spark"))

    hubs = spark.read.parquet(uri(PROCESSED_PREFIX, "gold/hub_connectivity", engine="spark"))
    print("Top 10 des hubs européens (destinations directes distinctes) :")
    hubs.orderBy("rank_europe").show(10, truncate=30)
    print("France :")
    hubs.filter(F.col("country") == "France").orderBy("rank_country").show(5, truncate=30)
    spark.read.parquet(uri(PROCESSED_PREFIX, "gold/country_concentration", engine="spark")).show(10)

    if WITH_ICEBERG:
        # Le runtime Iceberg doit correspondre à la version de Spark : en cas d'incompatibilité,
        # les couches Parquet restent la sortie de référence et l'étape Iceberg est signalée.
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS proj.openflights")
            for name, df in {**silver, **gold}.items():
                df.writeTo(f"proj.openflights.{name}").using("iceberg").createOrReplace()
            spark.sql("SELECT snapshot_id, committed_at, operation, summary['added-records'] AS added "
                      "FROM proj.openflights.hub_connectivity.snapshots").show(truncate=False)
        except Exception as exc:  # noqa: BLE001
            first_line = str(exc).strip().splitlines()[0][:200]
            print(f"ICEBERG IGNORE (Spark {spark.version}, {ICEBERG_PACKAGE}) : {first_line}")

    print(f"Durée totale pipeline Spark : {time.perf_counter() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
