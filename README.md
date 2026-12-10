# Hubs aériens européens : pipeline Big Data sur Onyxia

**Auteurs** : MAURENS Antoine ; BROUCHE Marwa.

**Prérequis** : un service Onyxia `vscode-pyspark` (testé avec 0,5 CPU / 400 Mi demandés, limites 2 CPU / 2,2 Gi),
qui fournit `uv`, `aws`, DuckDB (secret `s3_onyxia_connection`), Java et Spark 4.3. Le bucket personnel `user-<username>` doit exister (ouvrir une fois
l'explorateur de fichiers du portail). Accès Internet vers `raw.githubusercontent.com` et Maven Central (jars
`iceberg-spark-runtime` et, s'il manque, `hadoop-aws`).

**Dataset** : OpenFlights (aéroports, routes, compagnies, pays), <https://openflights.org/data>, fichiers du dépôt
<https://github.com/jpatokal/openflights> au commit figé `2e38b7b`. Licence : Open Database License (ODbL 1.0).
Téléchargé et déposé sur S3 le 2026-12-10 (date reprise dans les métadonnées de chaque objet). Taille brute : 3,91 Mo (4 fichiers CSV sans en-tête, 81 784 lignes).

**Problématique** : quels aéroports européens (UE-27, Royaume-Uni, Suisse, Norvège, Islande) offrent le plus de
destinations directes distinctes, et quelle part de ces destinations est long-courrier (plus de 3 000 km) ?
Où se situent les aéroports français, et à quel point chaque pays concentre-t-il son réseau sur un seul hub ?

**Chemins S3** (bucket `user-<username>`, égal à `$KUBERNETES_NAMESPACE`) :

| Couche | Préfixe |
|---|---|
| Raw (fichiers d'origine + `SHA256SUMS`) | `s3://user-<username>/bigdata_project/raw/openflights/` |
| Qualité (rapport DuckDB) | `s3://user-<username>/bigdata_project/processed/quality/` |
| Silver Parquet (`airports`, `airlines`, `routes`, `routes_quarantine`) | `s3://user-<username>/bigdata_project/processed/silver/` |
| Gold Parquet / CSV (`hub_connectivity`, `country_concentration`) | `s3://user-<username>/bigdata_project/processed/gold/` et `gold_csv/` |
| Tables Iceberg (optionnel, si le runtime Iceberg est compatible avec le Spark du service) | `s3://user-<username>/bigdata_project/processed/iceberg/openflights/` |

**Reproduction** (dans le terminal du service `vscode-pyspark`) :

```bash
cd /home/onyxia/work && git clone https://github.com/AntoineMaurens/bigdata_project.git && cd bigdata_project
uv sync                                  # environnement Python figé par uv.lock (duckdb, pyspark)
bash src/run_all.sh                      # enchaîne les 5 étapes, journaux horodatés dans logs/
```

Étapes lancées par `run_all.sh`, chacune relançable seule après `source src/env.sh` :

1. `bash src/01_ingest.sh` : téléchargement au commit figé, contrôle de taille (1 à 5 Mo) et des empreintes SHA-256,
   dépôt dans la couche raw avec métadonnées S3 (source, licence, date).
2. `uv run python src/02_profile_duckdb.py` : profilage qualité en SQL DuckDB directement sur S3.
3. `uv run python src/03_spark_pipeline.py` : PySpark raw -> silver -> gold, quarantaine des rejets, puis tables Iceberg
   si possible (le Spark 4.3 de l'image Onyxia n'a pas encore de runtime Iceberg : l'étape est alors signalée et
   ignorée ; `WITH_ICEBERG=0` pour la désactiver).
4. `uv run python src/04_verify.py [CDG ORY ...]` : vérification indépendante en Python pur, code de retour 1 si écart.
5. `uv run python src/05_benchmark.py` : mesures DuckDB CSV vs Parquet et tailles.

**Relance et reprise** : toutes les écritures sont en mode `overwrite` (Parquet) ou `createOrReplace` (Iceberg), donc
relancer une étape ou tout `run_all.sh` donne le même résultat sans doublons. Si DuckDB renvoie `InvalidAccessKeyId`,
les identifiants temporaires d'Onyxia ont expiré : recréer le secret `s3_onyxia_connection` (voir le lab DuckDB) ou
redémarrer le service. Hors Onyxia, `STORAGE=local bash src/run_all.sh` exécute la même pipeline sur un dossier local.

Les captures d'écran de preuve sont dans `evidence/` (voir `evidence/README.md`). Pas de manifeste Kubernetes :
tout tourne dans le pod du service Onyxia (`k8s/README.md`).
