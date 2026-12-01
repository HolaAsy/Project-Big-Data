import os

# --- MinIO ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_INTERNAL_URL = os.getenv("MINIO_INTERNAL_URL", "http://minio:9000")  # dibaca ClickHouse (jaringan Docker)
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
MINIO_SECURE = os.getenv("MINIO_SECURE", "false").lower() == "true"
BUCKET_RAW, BUCKET_PROCESSED = "ecom-raw", "ecom-processed"
SCALES = ["1x", "10x", "50x", "100x"]
FILE_FORMATS = ["csv", "parquet"]

# --- ClickHouse ---
CH_HOST = os.getenv("CH_HOST", "localhost")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_USER = os.getenv("CH_USER", "default")
CH_PASSWORD = os.getenv("CH_PASSWORD", "ch_pass123")
CH_DATABASE = "ecommerce"

SCHEMA = {
    "order_id": "String", "total_qty": "Int64", "total_weight_gr": "Int64",
    "total_returned_qty": "Int64", "total_diskon": "Int64",
    "product_categories": "String", "num_product_categories": "Int64",
    "status_pesanan": "LowCardinality(String)", "alasan_pembatalan": "LowCardinality(String)",
    "opsi_pengiriman": "LowCardinality(String)", "metode_pembayaran": "LowCardinality(String)",
    "kota_kabupaten": "LowCardinality(String)", "provinsi": "LowCardinality(String)",
    "ongkos_kirim_dibayar_oleh_pembeli": "Int64", "estimasi_potongan_biaya_pengiriman": "Int64",
    "total_pembayaran": "Int64", "perkiraan_ongkos_kirim": "Int64",
    "waktu_pesanan_dibuat": "DateTime64(6)", "source_file": "LowCardinality(String)",
    "waktu_imputasi": "Int8",
}


# --- Penamaan (satu sumber kebenaran) ---
def raw_prefix(ingest_date): return f"source=kaggle/ingest_date={ingest_date}/"
def processed_prefix(scale): return f"scale={scale}/"
def processed_object_key(scale, fmt): return f"{processed_prefix(scale)}dataset.{fmt}"
def local_dataset_name(scale, fmt): return f"dataset_{scale}.{fmt}"


def _check(scale, fmt):
    if scale not in SCALES or fmt not in FILE_FORMATS:
        raise ValueError(f"Skala/format tidak valid: {scale}/{fmt} (pilihan {SCALES} / {FILE_FORMATS})")


def table_s3(scale, fmt):  # orders_<format>_<skala>
    _check(scale, fmt)
    return f"orders_{fmt}_{scale}"


def table_mergetree(scale, fmt):  # orders_mergetree_<format>_<skala>
    _check(scale, fmt)
    return f"orders_mergetree_{fmt}_{scale}"


def all_tables():
    return [t for s in SCALES for f in FILE_FORMATS for t in (table_s3(s, f), table_mergetree(s, f))]


def s3_url(scale, fmt): return f"{MINIO_INTERNAL_URL}/{BUCKET_PROCESSED}/{processed_object_key(scale, fmt)}"
def clickhouse_format(fmt): return "CSVWithNames" if fmt == "csv" else "Parquet"
