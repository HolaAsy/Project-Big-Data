"""Langkah 2: buat database + 16 tabel ClickHouse (4 skala x {S3 CSV, S3 Parquet, MergeTree CSV, MergeTree Parquet}).
Jalankan: python 02_init_clickhouse.py [--reset]"""
import sys
import clickhouse_connect
import config as C

COLS = ",\n    ".join(f"`{n}` {t}" for n, t in C.SCHEMA.items())


def ddl_mergetree(scale, fmt):
    return f"""CREATE TABLE IF NOT EXISTS {C.CH_DATABASE}.{C.table_mergetree(scale, fmt)} (
    {COLS}
) ENGINE = MergeTree
PARTITION BY toYYYYMM(waktu_pesanan_dibuat)
ORDER BY (provinsi, status_pesanan, waktu_pesanan_dibuat)
SETTINGS index_granularity = 8192"""


def ddl_s3(scale, fmt):
    return f"""CREATE TABLE IF NOT EXISTS {C.CH_DATABASE}.{C.table_s3(scale, fmt)} (
    {COLS}
) ENGINE = S3('{C.s3_url(scale, fmt)}', '{C.MINIO_ACCESS_KEY}', '{C.MINIO_SECRET_KEY}', '{C.clickhouse_format(fmt)}')"""


def main():
    ch = clickhouse_connect.get_client(host=C.CH_HOST, port=C.CH_PORT, username=C.CH_USER, password=C.CH_PASSWORD)
    try:
        if "--reset" in sys.argv:
            ch.command(f"DROP DATABASE IF EXISTS {C.CH_DATABASE}")
            print(f"[!] Database {C.CH_DATABASE} dihapus.")
        ch.command(f"CREATE DATABASE IF NOT EXISTS {C.CH_DATABASE}")
        n = 0
        for scale in C.SCALES:
            print(f"\n[SKALA {scale}]")
            for fmt in C.FILE_FORMATS:
                for name, ddl, eng in ((C.table_s3(scale, fmt), ddl_s3, "S3 Engine"),
                                       (C.table_mergetree(scale, fmt), ddl_mergetree, "MergeTree")):
                    ch.command(ddl(scale, fmt))
                    print(f"  [OK] {name} ({eng})")
                    n += 1
        print(f"\n[SUCCESS] Database {C.CH_DATABASE}: {n} tabel siap.")
    finally:
        ch.close()


if __name__ == "__main__":
    main()
