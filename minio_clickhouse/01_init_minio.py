"""Langkah 1: buat bucket MinIO + aktifkan versioning pada bucket data mentah."""
from minio import Minio
from minio.commonconfig import ENABLED
from minio.versioningconfig import VersioningConfig
import config as C

client = Minio(C.MINIO_ENDPOINT, access_key=C.MINIO_ACCESS_KEY,
               secret_key=C.MINIO_SECRET_KEY, secure=C.MINIO_SECURE)
for bucket in (C.BUCKET_RAW, C.BUCKET_PROCESSED):
    if client.bucket_exists(bucket):
        print(f"[=] bucket sudah ada: {bucket}")
    else:
        client.make_bucket(bucket)
        print(f"[+] bucket dibuat   : {bucket}")
client.set_bucket_versioning(C.BUCKET_RAW, VersioningConfig(ENABLED))  # data mentah = sumber kebenaran
print(f"[+] versioning aktif: {C.BUCKET_RAW}")
