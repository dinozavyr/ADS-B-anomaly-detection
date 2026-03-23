# ADS-B Data Pipeline

Downloads ADS-B globe history archives from adsblol, stores split tar parts, and converts them to Parquet files organized by date.

## Setup

```bash
cp .env.template .env
# set S3 credentials and bucket
pip install pandas pyarrow requests tqdm python-dotenv numpy matplotlib cartopy scikit-learn
```

## Usage

```bash
python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07
python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07 --no-download
python adsb-pipeline.py --start=2024-01-01 --end=2024-01-07 --no-convert
```

## Notebooks

| Notebook | Purpose |
|---|---|
| `adsb-preprocess.ipynb` | Preprocessing |
| `adsb-flight-segmentation-sql.ipynb` | Flight segmentation via SQL |
| `adsb-gmm.ipynb` | Gaussian Mixture Model clustering |
| `adsb-iso-forest.ipynb` | Isolation Forest anomaly detection |
| `compare-spark-sql.ipynb` | Spark SQL comparison |
| `pretty-pictures.ipynb` | Visualizations |
