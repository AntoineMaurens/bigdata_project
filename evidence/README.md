# Preuves d'exécution

Chaque capture doit montrer le namespace Onyxia (`user-<username>`, affiché par le bandeau `=== [...] (namespace=...)`
des journaux et par l'invite du terminal) ainsi que la date et l'heure (horloge du système visible, ou `date` tapé
juste avant). Noms attendus :

| Fichier | Contenu |
|---|---|
| `01_s3_raw.png` | `aws s3 ls s3://$KUBERNETES_NAMESPACE/bigdata_project/raw/openflights/ --human-readable` + `head-object` (métadonnées) |
| `02_ingest_trace.png` | sortie de l'étape 01 (taille totale, SHA256SUMS, upload) |
| `03_duckdb_profile.png` | sortie de l'étape 02 (compteurs qualité, exemples réels) |
| `04_spark_trace.png` | sortie de l'étape 03 (version Spark, appId, comptages silver, rejets, top 10) |
| `05_spark_ui.png` | Spark UI (onglet Jobs ou SQL) pendant l'étape 03, avec l'URL du service |
| `06_iceberg_snapshots.png` | table des snapshots Iceberg en fin d'étape 03 |
| `07_verify.png` | sortie de l'étape 04 avec `VERIFICATION REUSSIE` |
| `08_benchmark.png` | sortie de l'étape 05 |
| `09_s3_processed.png` | `aws s3 ls s3://$KUBERNETES_NAMESPACE/bigdata_project/processed/ --recursive --human-readable` |
| `10_onyxia_explorer.png` | explorateur de fichiers du portail Onyxia sur `bigdata_project/` |
