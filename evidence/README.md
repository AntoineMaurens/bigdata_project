# Preuves d'exécution

Captures prises le 2026-12-10 dans le terminal du service `vscode-pyspark` d'Onyxia, après `bash src/run_all.sh`.
Chacune commence par un bandeau `### <capture> | Onyxia namespace=user-a-maurens-ece | pod ... | <date heure UTC>`,
et les journaux affichés gardent leur propre bandeau `=== [date] étape (namespace=...) ===`.

| Fichier | Contenu |
|---|---|
| `01_s3_raw.png` | contenu de `raw/openflights/` sur S3 et métadonnées de `routes.dat` |
| `02_ingest_trace.png` | trace de l'étape 01 (taille totale, contrôle 1-5 Mo, upload) |
| `03_duckdb_profile.png` | trace de l'étape 02 (compteurs qualité, exemples réels) |
| `04_spark_silver.png` | trace de l'étape 03 : version Spark, appId, comptages silver, rejets par motif |
| `05_spark_gold.png` | fin de l'étape 03 (comptages, Iceberg ignoré, durée) et top 10 lu dans `gold/hub_connectivity` sur S3 |
| `06_verify.png` | trace de l'étape 04 avec `VERIFICATION REUSSIE` |
| `07_benchmark.png` | trace de l'étape 05 (DuckDB CSV vs Parquet, tailles) |
| `08_s3_processed.png` | contenu de `processed/` sur S3 (quality, silver, gold) |
