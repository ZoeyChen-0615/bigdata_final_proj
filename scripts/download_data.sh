#!/usr/bin/env bash
# Download the Olist dataset (Kaggle: olistbr/brazilian-ecommerce) into data/raw/ using kagglehub inside a throwaway Docker
# container, so nothing is installed on the host. In testing this worked without Kaggle credentials; if Kaggle ever asks
# for them, set KAGGLE_USERNAME / KAGGLE_KEY or download manually from the dataset page and unzip the CSVs into data/raw/.
# The data is not stored in this repository. Optional: DEST=<dir> to download somewhere else.
set -euo pipefail
cd "$(dirname "$0")/.."
DEST="${DEST:-data/raw}"
mkdir -p "$DEST"
if [ -f "$DEST/olist_orders_dataset.csv" ]; then echo "Olist files already present in $DEST"; exit 0; fi
OUT="$(cd "$DEST" && pwd)"
docker run --rm -e KAGGLE_USERNAME -e KAGGLE_KEY -v "$OUT":/out python:3.12-slim sh -c '
  pip install -q kagglehub >/dev/null 2>&1 &&
  python - <<PY
import glob, shutil, kagglehub
p = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
for f in glob.glob(p + "/*.csv"):
    shutil.copy(f, "/out")
print("copied", len(glob.glob("/out/*.csv")), "csv files")
PY
' || { echo "Automatic download failed. Manual path: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce -> download -> unzip the CSVs into $DEST/" >&2; exit 1; }
echo "downloaded to $DEST"
