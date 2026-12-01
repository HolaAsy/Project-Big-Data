"""Konfigurasi jalur B (HDFS + Spark SQL), pembanding jalur A (MinIO + ClickHouse). Dibaca oleh benchmark_hdfs.py.

Sumber data : C:\\Project_BigData\\data\\output\\skenario  (di container: /data, hanya-baca)
              dataset_<skala>.csv dan dataset_<skala>.parquet (1x, 10x, 50x, 100x) + skema_kolom.csv, summary_skenario.csv
Tujuan HDFS : /ecom-processed/scale=<skala>/dataset_<skala>.{csv,parquet}   dan   /ecom-processed/_meta/*.csv
Semua file diunggah; kueri Spark SQL dijalankan pada CSV dan Parquet (tabel orders_<format>_<skala>)."""
import os
from pathlib import Path

HDFS_URL = os.getenv("HDFS_URL", "hdfs://namenode:8020")  # alamat HDFS dari dalam jaringan Docker
DATA_DIR = os.getenv("DATA_DIR", "/data")                 # = C:\Project_BigData\data\output\skenario
HDFS_ROOT, HDFS_META = "/ecom-processed", "/ecom-processed/_meta"
SCALES = ["1x", "10x", "50x", "100x"]
FILE_FORMATS = ["csv", "parquet"]

# Skema kolom (sama dengan jalur A). CSV dibaca sebagai teks lalu di-CAST ke tipe ini berdasarkan NAMA kolom.
SCHEMA = {
    "order_id": "string", "total_qty": "bigint", "total_weight_gr": "bigint", "total_returned_qty": "bigint",
    "total_diskon": "bigint", "product_categories": "string", "num_product_categories": "bigint",
    "status_pesanan": "string", "alasan_pembatalan": "string", "opsi_pengiriman": "string",
    "metode_pembayaran": "string", "kota_kabupaten": "string", "provinsi": "string",
    "ongkos_kirim_dibayar_oleh_pembeli": "bigint", "estimasi_potongan_biaya_pengiriman": "bigint",
    "total_pembayaran": "bigint", "perkiraan_ongkos_kirim": "bigint",
    "waktu_pesanan_dibuat": "timestamp", "source_file": "string", "waktu_imputasi": "int",
}


def local_file(data_dir, scale, fmt) -> Path:
    return Path(data_dir) / f"dataset_{scale}.{fmt}"


def meta_files(data_dir) -> list:
    """File pendukung (skema_kolom.csv, summary_skenario.csv, ...): semua file yang bukan dataset_*."""
    return sorted(p for p in Path(data_dir).iterdir() if p.is_file() and not p.name.startswith("dataset_"))


def hdfs_dir(scale) -> str:
    return f"{HDFS_ROOT}/scale={scale}"


def hdfs_path(scale, fmt) -> str:
    return f"{hdfs_dir(scale)}/dataset_{scale}.{fmt}"


def view_name(scale, fmt) -> str:  # orders_<format>_<skala>, sama dengan nama tabel S3 Engine di jalur A
    return f"orders_{fmt}_{scale}"


# Empat kueri: SAMA dengan jalur A, hanya Q4 memakai date_trunc (Spark) sebagai padanan toStartOfMonth (ClickHouse).
QUERIES = {
    "Q1_pesanan_per_provinsi": "SELECT provinsi, count(*) AS pesanan, sum(total_pembayaran) AS total_bayar "
                               "FROM {t} GROUP BY provinsi ORDER BY total_bayar DESC",
    "Q2_status_pesanan": "SELECT status_pesanan, count(*) AS pesanan, avg(total_pembayaran) AS rata_bayar "
                         "FROM {t} GROUP BY status_pesanan ORDER BY pesanan DESC",
    "Q3_metode_pembayaran": "SELECT metode_pembayaran, count(*) AS pesanan, sum(total_pembayaran) AS total_bayar "
                            "FROM {t} GROUP BY metode_pembayaran ORDER BY total_bayar DESC",
    "Q4_tren_bulanan_antarwilayah": "SELECT date_trunc('month', waktu_pesanan_dibuat) AS bulan, provinsi, "
                                    "count(*) AS pesanan, sum(total_pembayaran) AS total_bayar FROM {t} "
                                    "GROUP BY bulan, provinsi ORDER BY bulan, total_bayar DESC",
}
