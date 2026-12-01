"""Langkah 3: unggah dataset hasil preprocessing ke MinIO (file apa adanya).
Input : ../data/output/skenario/dataset_<skala>.{csv,parquet}  -> ecom-processed/scale=<skala>/dataset.<format>
Raw   : ../data/raw/all_months_clean.csv (jika ada)            -> ecom-raw/source=kaggle/ingest_date=<tanggal>/"""
from datetime import date
from pathlib import Path
from minio import Minio
import config as C

DATA_DIR = Path(__file__).resolve().parent.parent / "data"  # satu tingkat di atas folder proyek
SKENARIO_DIR = DATA_DIR / "output" / "skenario"
RAW_FILE = DATA_DIR / "raw" / "all_months_clean.csv"


def upload(client, bucket, key, path, ctype):
    client.fput_object(bucket, key, str(path), content_type=ctype)
    print(f"[+] {path.name:25} {path.stat().st_size / 1e6:8.2f} MB -> {bucket}/{key}")


def main():
    client = Minio(C.MINIO_ENDPOINT, access_key=C.MINIO_ACCESS_KEY, secret_key=C.MINIO_SECRET_KEY, secure=C.MINIO_SECURE)
    files = [(s, f, SKENARIO_DIR / C.local_dataset_name(s, f)) for s in C.SCALES for f in C.FILE_FORMATS]
    missing = [str(p) for _, _, p in files if not p.is_file()]
    if missing:
        raise SystemExit("[!] File tidak ditemukan:\n" + "\n".join(f"    - {m}" for m in missing))

    print("\n=== UPLOAD DATASET PROCESSED ===")
    for scale, fmt, path in files:
        upload(client, C.BUCKET_PROCESSED, C.processed_object_key(scale, fmt), path,
               "text/csv" if fmt == "csv" else "application/octet-stream")

    print("\n=== UPLOAD DATA RAW ===")
    if RAW_FILE.is_file():
        upload(client, C.BUCKET_RAW, C.raw_prefix(date.today().isoformat()) + RAW_FILE.name, RAW_FILE, "text/csv")
    else:
        print(f"[=] File raw tidak ditemukan, dilewati: {RAW_FILE}")
    print("\n[OK] Upload selesai.")


if __name__ == "__main__":
    main()
