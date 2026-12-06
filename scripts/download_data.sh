#!/usr/bin/env bash
# Download the Olist dataset into data/raw/. Requires Kaggle credentials (kaggle CLI + ~/.kaggle/kaggle.json,
# or KAGGLE_USERNAME/KAGGLE_KEY). The data is NOT redistributed in this repo; accept the dataset terms on Kaggle first.
set -euo pipefail
cd "$(dirname "$0")/.."
DEST=data/raw
if ls "$DEST"/olist_orders_dataset.csv >/dev/null 2>&1; then echo "Olist files already present in $DEST"; exit 0; fi
if ! command -v kaggle >/dev/null 2>&1 || { [ ! -f "$HOME/.kaggle/kaggle.json" ] && [ -z "${KAGGLE_KEY:-}" ]; }; then
  cat >&2 <<MSG
Cannot download automatically (kaggle CLI and/or credentials not found).
Manual path:
  1. Sign in at https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce and click Download.
  2. Unzip the CSVs into $DEST/ (olist_orders_dataset.csv, olist_order_items_dataset.csv, olist_order_payments_dataset.csv,
     olist_customers_dataset.csv, olist_products_dataset.csv, product_category_name_translation.csv, olist_sellers_dataset.csv).
  3. Re-run scripts/run_batch.sh  (it automatically prefers data/raw over the synthetic fixture).
Or install the CLI:  pip install kaggle  and put your API token in ~/.kaggle/kaggle.json
MSG
  exit 1
fi
kaggle datasets download -d olistbr/brazilian-ecommerce -p "$DEST" --unzip
echo "downloaded to $DEST"
