#!/usr/bin/env bash
# Variables communes, à sourcer : `source src/env.sh`
# Sur Onyxia, le bucket personnel porte le nom du namespace (user-<username>).
export OPENFLIGHTS_COMMIT="2e38b7b630b1ad1341e36357ede6eb8b8247d544"
export PROJECT_PREFIX="${PROJECT_PREFIX:-bigdata_project}"

if [ "${STORAGE:-s3}" = "local" ]; then
  # Mode de test hors Onyxia : un dossier local joue le rôle du bucket
  export BUCKET="${BUCKET:-local-bucket}"
  export LOCAL_ROOT="${LOCAL_ROOT:-$PWD/data/local_s3}"
else
  export BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}"
  export S3_ENDPOINT_URL="$(aws configure get endpoint_url --profile default 2>/dev/null || echo "https://$AWS_S3_ENDPOINT")"
fi

export RAW_PREFIX="$PROJECT_PREFIX/raw/openflights"
export PROCESSED_PREFIX="$PROJECT_PREFIX/processed"
echo "BUCKET=$BUCKET RAW=s3://$BUCKET/$RAW_PREFIX PROCESSED=s3://$BUCKET/$PROCESSED_PREFIX"
