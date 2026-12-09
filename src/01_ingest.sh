#!/usr/bin/env bash
# Étape 1 : télécharger les fichiers OpenFlights (commit figé) et les déposer tels quels dans S3 (couche raw).
set -euo pipefail
cd "$(dirname "$0")/.."
source src/env.sh

FILES="airports routes airlines countries"
BASE_URL="https://raw.githubusercontent.com/jpatokal/openflights/$OPENFLIGHTS_COMMIT/data"
mkdir -p data/raw

for f in $FILES; do
  curl -sSfL -o "data/raw/$f.dat" "$BASE_URL/$f.dat"
done

# Contrôle de la contrainte de taille de l'énoncé (1 Mo à 5 Mo au total)
TOTAL=$(cat data/raw/*.dat | wc -c)
echo "Taille totale des données brutes : $TOTAL octets"
if [ "$TOTAL" -lt 1000000 ] || [ "$TOTAL" -gt 5000000 ]; then
  echo "ERREUR : taille hors de l'intervalle 1-5 Mo" >&2
  exit 1
fi
( cd data/raw && sha256sum *.dat > SHA256SUMS && wc -l *.dat )

DOWNLOAD_DATE=$(date -u +%Y-%m-%d)
if [ "${STORAGE:-s3}" = "local" ]; then
  mkdir -p "$LOCAL_ROOT/$BUCKET/$RAW_PREFIX"
  cp data/raw/*.dat data/raw/SHA256SUMS "$LOCAL_ROOT/$BUCKET/$RAW_PREFIX/"
  ls -l "$LOCAL_ROOT/$BUCKET/$RAW_PREFIX/"
else
  for f in $FILES; do
    aws s3 --profile default cp "data/raw/$f.dat" "s3://$BUCKET/$RAW_PREFIX/$f.dat" \
      --metadata "source=openflights,commit=$OPENFLIGHTS_COMMIT,download_date=$DOWNLOAD_DATE,license=ODbL-1.0"
  done
  aws s3 --profile default cp data/raw/SHA256SUMS "s3://$BUCKET/$RAW_PREFIX/SHA256SUMS"
  aws s3 --profile default ls "s3://$BUCKET/$RAW_PREFIX/" --human-readable
  aws s3api --profile default head-object --bucket "$BUCKET" --key "$RAW_PREFIX/routes.dat"
fi
