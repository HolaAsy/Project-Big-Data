# Jalur B: HDFS + Spark SQL (Teknologi Pembanding)

Proyek: *Arsitektur Penyimpanan MinIO dan ClickHouse untuk Analisis Data Transaksi E-Commerce di Indonesia* (Kelompok 4, Big Data).
Folder ini adalah **pembanding** jalur A (MinIO + ClickHouse). Data, metrik, nama file hasil, dan kolom hasilnya dibuat sama
dengan jalur A supaya kedua teknologi bisa dibandingkan langsung. **CSV dan Parquet diukur terpisah** di setiap metrik.

## 1. Struktur folder

```
C:\Project_BigData\
├── data\output\skenario\          <- SEMUA file diunggah ke HDFS
│   ├── dataset_{1x,10x,50x,100x}.csv dan .parquet
│   └── skema_kolom.csv, summary_skenario.csv
└── hdfs_parquet\                  <- folder ini
    ├── benchmark_hdfs.py  config.py  docker-compose.yml  Dockerfile  hadoop.env
    └── results\  (benchmark_detail.csv, benchmark_ringkasan.csv, grafik_benchmark.png)
```

Di container, `data\output\skenario` terpasang sebagai `/data` (hanya baca). Tata letak di HDFS:

```
/ecom-processed/scale=1x/dataset_1x.csv      /ecom-processed/_meta/skema_kolom.csv
/ecom-processed/scale=1x/dataset_1x.parquet  /ecom-processed/_meta/summary_skenario.csv
/ecom-processed/scale=10x/...  scale=50x/...  scale=100x/...
```

## 2. Alur pengujian (per skala x format)

1. **write_hdfs**: unggah satu file ke HDFS (diulang `--repeat`; file dihapus dulu di luar pengukuran), lalu ukurannya diverifikasi.
2. **read_hdfs**: baca file dari HDFS sampai habis (diulang `--repeat`).
3. **registrasi_tabel**: file didaftarkan sebagai tabel sementara Spark `orders_<format>_<skala>` (nama sama dengan tabel S3 Engine jalur A);
   jumlah baris diverifikasi sama dengan Parquet sumber. CSV dibaca sebagai teks lalu di-CAST ke tipe kolom berdasarkan **nama** kolom.
4. **query_spark_Q1..Q4**: empat kueri Spark SQL langsung pada file di HDFS (1 pemanasan tidak dihitung, lalu `--runs` eksekusi terukur).

File pendukung (`skema_kolom.csv`, `summary_skenario.csv`) diunggah sekali (`write_hdfs_meta`, skala `meta`).

## 3. Metrik pengujian (sama dengan jalur A)

| Metrik | Metode pengukuran | Satuan | Kolom / fase di `benchmark_ringkasan.csv` |
|---|---|---|---|
| Write/Ingestion Time | durasi unggah file ke HDFS sampai selesai | detik | fase `write_hdfs` → `detik_median` |
| Read Time | durasi membaca file dari HDFS | detik | fase `read_hdfs` → `detik_median` |
| Query Execution Time | `time.perf_counter()` di Python, median | detik | fase `query_spark_Q1…Q4` → `detik_median` |
| Throughput | MB file / waktu dan baris / waktu | MB/s, baris/s | `mb_per_s_median`, `rows_per_s_median` |
| Storage size | ukuran file di HDFS dan ruang terpakai (+replikasi) | MB | `hdfs_file_mb`, `hdfs_ruang_terpakai_mb` |
| CPU Usage | rata-rata dan maksimum, seluruh sistem | % | `cpu_avg_pct`, `cpu_max_pct` |
| Memory Usage | RAM puncak, seluruh sistem | MB | `mem_max_mb` |
| Success rate | % operasi dan query berhasil dari seluruh percobaan | % | `percobaan`, `berhasil`, `success_rate_pct` |

Kolom `benchmark_ringkasan.csv`: `scale, format, phase, percobaan, berhasil, detik_median, mb_per_s_median, rows_per_s_median,
cpu_avg_pct, cpu_max_pct, mem_max_mb, success_rate_pct, rows, hdfs_file_mb, hdfs_ruang_terpakai_mb`.
`benchmark_detail.csv` berisi satu baris per percobaan (termasuk `repeat`, `run_type` = ukur/warmup, `error`).
Success rate menghitung semua percobaan, termasuk pemanasan dan fase `registrasi_tabel`.

## 4. Cara menjalankan

Syarat: Docker Desktop berjalan, dan jalur A dihentikan dulu (`docker compose stop` di folder jalur A) agar CPU/RAM tidak berebut.

1. `cd C:\Project_BigData\hdfs_parquet`
2. `docker pull apache/hadoop:3` (jika gagal, ganti tag di `Dockerfile`: `3.4.1` atau `3.3.6`)
3. `docker compose up -d --build` (build pertama beberapa menit)
4. Buka http://localhost:9870 → Overview harus menunjukkan **1 Live DataNode**
5. Uji kecil: `docker compose exec spark python benchmark_hdfs.py --scales 1x --repeat 2 --runs 3`
6. Penuh: `docker compose exec spark python benchmark_hdfs.py --repeat 5`
7. Selesai: `docker compose stop` (jangan `down -v`, karena data HDFS ikut terhapus)

Opsi: `--repeat N` (write/read, default 5), `--runs N` (eksekusi terukur per query, default 6), `--warmup N` (default 1),
`--scales 1x 10x`, `--memori 3g`, `--no-cpu`, `--grafik-saja` (gambar ulang grafik dari `results\benchmark_ringkasan.csv`).
Grafik dibuat otomatis di akhir. Awal skrip mencetak daftar file di `/data`; pastikan semua file yang diharapkan muncul.

## 5. Grafik `grafik_benchmark.png`

Sebelas panel, CSV vs Parquet, tata letak dan warna sama dengan jalur A (Parquet biru, CSV oranye):
1 Write Time, 2 Read Time, 3a Query (rata-rata Q1–Q4), 3b Query per query, 4a Throughput MB/s, 4b Throughput baris/s,
5 Storage Size, 6a CPU rata-rata, 6b CPU maksimum, 7 RAM puncak, 8 Success Rate. Setiap batang/titik diberi nilai aslinya.

## 6. Bukti untuk dokumentasi (tangkapan layar)

1. `docker compose ps`: namenode, datanode, spark berstatus Up
2. http://localhost:9870 → **Overview** (NameNode aktif, 1 DataNode hidup)
3. http://localhost:9870 → **Utilities → Browse the file system** → `/ecom-processed/scale=…` dan `/ecom-processed/_meta`
4. terminal hasil `benchmark_hdfs.py` (baris `[OK]` dan ringkasan akhir)
5. `results\benchmark_ringkasan.csv` dan `results\grafik_benchmark.png`

## 7. Perbedaan dengan jalur A (tulis di laporan)

- **Tidak ada langkah ingestion.** Spark membaca CSV/Parquet langsung dari HDFS, jadi padanan "waktu muat ClickHouse" tidak ada.
  Padanan terdekat jalur A adalah query ke tabel S3 Engine (file dibaca dari penyimpanan objek setiap query).
- **Spark tidak menyimpan cache antar-query:** setiap query membaca (dan untuk CSV, mem-parse) ulang file dari HDFS.
- **Mesin kueri berbeda** (Spark SQL vs ClickHouse). Yang dibandingkan adalah kombinasi sistem, bukan murni media penyimpanan.
  Spark punya biaya mulai (perencanaan kueri, penjadwalan), sehingga query kecil tidak otomatis lebih cepat.
- **Q1–Q3 identik** dengan jalur A. Q4 memakai `date_trunc('month', …)`, padanan `toStartOfMonth(…)` di ClickHouse.
- **MB/s dihitung dari ukuran file.** CSV jauh lebih besar dari Parquet, jadi MB/s CSV terlihat tinggi; baris/s lebih adil.
- **CPU/RAM = seluruh sistem** (NameNode + DataNode + Spark, via `psutil` di WSL2), sama dengan jalur A. RAM nyaris konstan
  karena didominasi Docker dan sistem operasi, sehingga tidak cukup untuk menyimpulkan satu format lebih hemat memori.
- **Satu mesin, satu node, localhost:** tanpa latensi jaringan. Replikasi blok = 1, jadi ketahanan data HDFS tidak teruji
  dan "ruang terpakai" sama dengan ukuran file.
- **Data 10x–100x adalah hasil replikasi**, jadi kompresi Parquet lebih baik dari data asli.

## 8. Bila ada masalah

| Gejala | Tindakan |
|---|---|
| gagal `docker pull apache/hadoop:3` | ganti tag di `Dockerfile` (`3.4.1`, `3.3.6`) |
| `Live DataNodes = 0` | tunggu 30 detik, lalu `docker compose restart datanode` |
| pesan "safe mode" / menunggu HDFS | normal beberapa detik pertama; skrip menunggu otomatis (maks. 2 menit) |
| `Parquet type not supported: INT64 (TIMESTAMP(NANOS…))` | kolom waktu di file memakai nanodetik; tulis ulang Parquet dengan `coerce_timestamps="us"` |
| fase `registrasi_tabel` CSV gagal (kolom/tipe) | periksa nama kolom di header CSV terhadap `SCHEMA` di `config.py` |
| `Folder data tidak ada: /data` atau `Dataset tidak ditemukan` | pastikan `C:\Project_BigData\data\output\skenario` ada dan sejajar dengan folder `hdfs_parquet`, lalu `docker compose up -d` ulang |
| kehabisan memori | naikkan batas memori Docker (`.wslconfig`) atau pakai `--memori 1g` |
| waktu tulis tiba-tiba puluhan detik | `wsl --shutdown`, restart Docker Desktop, ulangi |
