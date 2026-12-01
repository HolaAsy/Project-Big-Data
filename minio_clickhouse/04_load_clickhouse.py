"""Langkah 4: benchmark ingestion MinIO -> S3 Engine -> MergeTree.
Sumber : orders_<format>_<skala>            Tujuan: orders_mergetree_<format>_<skala>
Hasil  : results/load_metrics.csv"""
import csv
import time
from pathlib import Path
import clickhouse_connect
from minio import Minio
import config as C

FIELDS = ["scale", "format", "source_table", "target_table", "source_rows", "rows", "load_seconds",
          "clickhouse_compressed_bytes", "clickhouse_uncompressed_bytes", "minio_source_object", "minio_source_bytes"]


def engine_of(ch, table):
    rows = ch.query("SELECT engine FROM system.tables WHERE database=%(d)s AND name=%(t)s",
                    parameters={"d": C.CH_DATABASE, "t": table}).result_rows
    if not rows:
        raise RuntimeError(f"Tabel tidak ditemukan: {C.CH_DATABASE}.{table} (jalankan 02_init_clickhouse.py)")
    return rows[0][0]


def columns_of(ch, table):
    rows = ch.query("SELECT name FROM system.columns WHERE database=%(d)s AND table=%(t)s ORDER BY position",
                    parameters={"d": C.CH_DATABASE, "t": table}).result_rows
    return [r[0] for r in rows]


def benchmark(ch, minio, scale, fmt):
    src_t, dst_t = C.table_s3(scale, fmt), C.table_mergetree(scale, fmt)
    src, dst = f"{C.CH_DATABASE}.{src_t}", f"{C.CH_DATABASE}.{dst_t}"
    key = C.processed_object_key(scale, fmt)
    print(f"\n{'=' * 80}\n[PROCESS] SKALA {scale} | FORMAT {fmt.upper()}\n{'=' * 80}")

    minio_bytes = minio.stat_object(C.BUCKET_PROCESSED, key).size  # gagal jelas jika object belum diunggah
    if engine_of(ch, src_t) != "S3":
        raise RuntimeError(f"{src_t} bukan S3 Engine")
    if "MergeTree" not in engine_of(ch, dst_t):
        raise RuntimeError(f"{dst_t} bukan MergeTree")
    cols = columns_of(ch, src_t)
    if cols != columns_of(ch, dst_t):
        raise RuntimeError(f"Kolom {src_t} dan {dst_t} berbeda")
    cols_sql = ", ".join(f"`{c}`" for c in cols)

    src_rows = ch.query(f"SELECT count() FROM {src}").first_row[0]
    if src_rows == 0:
        raise RuntimeError(f"Tabel sumber kosong: {src}")
    print(f"[INFO] {key} ({minio_bytes / 1e6:.2f} MB) | {src} -> {dst} | {src_rows:,} baris")

    ch.command(f"TRUNCATE TABLE {dst}")
    t0 = time.perf_counter()
    ch.command(f"INSERT INTO {dst} ({cols_sql}) SELECT {cols_sql} FROM {src}")
    seconds = time.perf_counter() - t0
    ch.command(f"OPTIMIZE TABLE {dst} FINAL")

    rows = ch.query(f"SELECT count() FROM {dst}").first_row[0]
    comp, uncomp = ch.query("SELECT sum(data_compressed_bytes), sum(data_uncompressed_bytes) FROM system.parts "
                            "WHERE database=%(d)s AND table=%(t)s AND active",
                            parameters={"d": C.CH_DATABASE, "t": dst_t}).first_row
    if rows != src_rows:
        raise RuntimeError(f"Jumlah baris tidak sesuai: sumber {src_rows:,} != target {rows:,}")
    print(f"[OK] {seconds:.3f} detik | CH compressed {int(comp or 0) / 1e6:.2f} MB | uncompressed {int(uncomp or 0) / 1e6:.2f} MB")
    return {"scale": scale, "format": fmt.upper(), "source_table": src_t, "target_table": dst_t,
            "source_rows": src_rows, "rows": rows, "load_seconds": round(seconds, 3),
            "clickhouse_compressed_bytes": int(comp or 0), "clickhouse_uncompressed_bytes": int(uncomp or 0),
            "minio_source_object": key, "minio_source_bytes": minio_bytes}


def main():
    out = Path(__file__).resolve().parent / "results" / "load_metrics.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    ch = clickhouse_connect.get_client(host=C.CH_HOST, port=C.CH_PORT, username=C.CH_USER,
                                       password=C.CH_PASSWORD, database=C.CH_DATABASE)
    minio = Minio(C.MINIO_ENDPOINT, access_key=C.MINIO_ACCESS_KEY, secret_key=C.MINIO_SECRET_KEY, secure=C.MINIO_SECURE)
    results = []
    try:
        if not minio.bucket_exists(C.BUCKET_PROCESSED):
            raise RuntimeError(f"Bucket tidak ditemukan: {C.BUCKET_PROCESSED}")
        total = len(C.SCALES) * len(C.FILE_FORMATS)
        for scale in C.SCALES:
            for fmt in C.FILE_FORMATS:
                results.append(benchmark(ch, minio, scale, fmt))
                with open(out, "w", newline="", encoding="utf-8") as f:  # simpan tiap pengujian selesai
                    w = csv.DictWriter(f, fieldnames=FIELDS)
                    w.writeheader()
                    w.writerows(results)
                print(f"[PROGRESS] {len(results)}/{total}")
        print(f"\n[SUCCESS] {len(results)} pengujian selesai -> {out}")
        for r in results:
            print(f"- {r['target_table']} | {r['rows']:,} baris")
    except Exception as e:
        print(f"\n[ERROR] {e}\n[INFO] Pengujian berhasil sebelum error: {len(results)}")
        raise
    finally:
        ch.close()


if __name__ == "__main__":
    main()
