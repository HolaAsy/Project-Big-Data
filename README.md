# Arsitektur Penyimpanan MinIO dan ClickHouse untuk Analisis Data Transaksi E-Commerce di Indonesia

Proyek mata kuliah **Big Data**, **Kelompok 4**.

Proyek ini membandingkan dua cara menyimpan dan menganalisis data transaksi e-commerce Indonesia, pada empat skala data (1x sampai 100x) dan dua format file (CSV dan Parquet):

| Jalur | Teknologi | Peran |
|---|---|---|
| **A** (utama) | **MinIO + ClickHouse** | penyimpanan objek (S3) sebagai data lake, database kolom ClickHouse sebagai mesin analitik |
| **B** (pembanding) | **HDFS + Spark SQL** | penyimpanan terdistribusi Hadoop, Spark SQL sebagai mesin query |

Kedua jalur menjalankan **empat query yang sama** dan diukur dengan **delapan metrik yang sama**, sehingga hasilnya bisa dibandingkan langsung.

---

## Daftar isi

1. [Hasil singkat](#1-hasil-singkat)
2. [Latar belakang dan tujuan](#2-latar-belakang-dan-tujuan)
3. [Arsitektur](#3-arsitektur)
4. [Dataset](#4-dataset)
5. [Struktur folder](#5-struktur-folder)
6. [Prasyarat](#6-prasyarat)
7. [Cara menjalankan jalur A (MinIO + ClickHouse)](#7-cara-menjalankan-jalur-a-minio--clickhouse)
8. [Cara menjalankan jalur B (HDFS + Spark SQL)](#8-cara-menjalankan-jalur-b-hdfs--spark-sql)
9. [Query yang diuji](#9-query-yang-diuji)
10. [Metrik pengujian dan cara mengukurnya](#10-metrik-pengujian-dan-cara-mengukurnya)
11. [Hasil lengkap skala 100x](#12-hasil-lengkap-skala-100x)

---

## 1. Hasil singkat

Angka di bawah dari skala **100x (2.084.800 baris)**. Waktu dalam detik, memakai **median**.

| Pertanyaan | Hasil |
|---|---|
| Format mana yang lebih baik? | **Parquet** lebih kecil (37,84 MB vs 438,41 MB, sekitar 11,6×) dan lebih cepat ditulis, dibaca, dan di-query dibanding CSV di semua teknologi. |
| Query tercepat? | Tabel **ClickHouse MergeTree**: rata-rata Q1–Q4 sekitar **0,14 detik**, hampir sama untuk CSV (0,136) maupun Parquet (0,139). |
| Spark SQL vs ClickHouse? | Pada Parquet: Spark SQL di HDFS **0,520 detik**, ClickHouse MergeTree **0,139 detik** (sekitar 3,7× lebih cepat). Pada CSV selisihnya lebih besar (2,299 vs 0,136). |
| Ukuran di ClickHouse? | Terkompresi hanya **12,47 MB** (lihat catatan di [bagian 13](#13-batasan-dan-catatan-penting): sebagian karena data 10x–100x adalah salinan). |
| Keandalan pengujian? | Semua percobaan berhasil: **504/504** (jalur A) dan **313/313** (jalur B). |

**Rekomendasi:** simpan data sebagai **Parquet di MinIO**, lalu muat ke tabel **MergeTree** di ClickHouse untuk query interaktif.

Grafik lengkap: [`minio_clickhouse/results/grafik_benchmark.png`](minio_clickhouse/results/grafik_benchmark.png) dan [`hdfs_parquet/results/grafik_benchmark.png`](hdfs_parquet/results/grafik_benchmark.png).

---

## 2. Latar belakang dan tujuan

**Masalah.** Transaksi e-commerce di Indonesia terus bertambah. Pihak bisnis perlu menjawab pertanyaan seperti: provinsi mana yang pesanannya terbanyak, berapa porsi tiap status pesanan, metode pembayaran apa yang dominan, dan bagaimana tren bulanan antarwilayah. Jawabannya harus cepat walaupun datanya besar.

**Tujuan.** Menentukan arsitektur penyimpanan yang cepat, hemat tempat, dan andal dengan membandingkan MinIO + ClickHouse dan HDFS + Spark SQL pada format CSV dan Parquet.

---

## 3. Arsitektur

### Jalur A: MinIO + ClickHouse

```
  File lokal                MinIO                    ClickHouse
 ┌───────────┐  write   ┌──────────────┐  read   ┌──────────────────┐  ingestion  ┌──────────────────────┐
 │ CSV dan   │ ───────► │ ecom-processed│ ◄────── │ Tabel S3 Engine  │ ──────────► │ Tabel MergeTree      │
 │ Parquet   │          │ scale=<skala>/│         │ (penunjuk file,  │ INSERT ...  │ (data tersimpan lokal│
 │ 4 skala   │          │ dataset.<fmt> │         │  tanpa data)     │ SELECT      │  dan terkompresi)    │
 └───────────┘          └──────────────┘         └──────────────────┘             └──────────────────────┘
```

- **MinIO** menyimpan file apa adanya di dua bucket: `ecom-raw` (data mentah, versioning aktif) dan `ecom-processed` (dataset skenario).
- **Tabel S3 Engine** (`orders_<format>_<skala>`) tidak menyimpan data. Ia hanya menunjuk ke file di MinIO, sehingga **setiap query membaca ulang file**.
- **Tabel MergeTree** (`orders_mergetree_<format>_<skala>`) menyimpan data di dalam ClickHouse, dikompresi per kolom, dipartisi per bulan, dan diurutkan menurut `(provinsi, status_pesanan, waktu_pesanan_dibuat)`.
- **Ingestion** adalah proses menyalin data dari tabel S3 Engine ke tabel MergeTree (`INSERT INTO ... SELECT * FROM ...`) satu kali, di dalam ClickHouse.
- Total ada **16 tabel**: 4 skala × 2 format × 2 jenis (S3 Engine dan MergeTree).

### Jalur B: HDFS + Spark SQL

```
  File lokal                  HDFS                              Spark SQL (mode lokal)
 ┌───────────┐  write   ┌──────────────────────────┐  read  ┌────────────────────────┐
 │ CSV dan   │ ───────► │ /ecom-processed/         │ ◄───── │ Tabel sementara        │
 │ Parquet   │          │   scale=<skala>/         │        │ orders_<format>_<skala>│
 │ 4 skala   │          │   dataset_<skala>.<fmt>  │        │ (langsung ke file)     │
 └───────────┘          └──────────────────────────┘        └────────────────────────┘
```

- HDFS terdiri dari **1 NameNode + 1 DataNode**, replikasi blok = 1 (lab satu mesin).
- Spark berjalan dalam **mode lokal** (`local[*]`) di satu container, tanpa ingestion dan tanpa cache antar-query.
- Semua file CSV dan Parquet diunggah; file pendukung (`skema_kolom.csv`, `summary_skenario.csv`) ke `/ecom-processed/_meta/`.

### Perbedaan penting antara kedua jalur

- Jalur B **tidak punya langkah ingestion**; padanan terdekatnya di jalur A adalah query ke tabel S3 Engine.
- Mesin query berbeda (Spark SQL vs ClickHouse). Yang dibandingkan adalah **sistem lengkap**, bukan murni media penyimpanan.
- Query Q4 memakai `date_trunc('month', ...)` di Spark dan `toStartOfMonth(...)` di ClickHouse; selebihnya identik.

---

## 4. Dataset

Data transaksi e-commerce Indonesia (sumber: Kaggle), 20 kolom, **terstruktur** (tabel). Kolom `product_categories` berisi daftar kategori produk dalam satu teks (semi-terstruktur). Tidak ada data tidak terstruktur seperti gambar atau ulasan.

### Skala data

| Skala | Jumlah baris | Ukuran CSV | Ukuran Parquet |
|---|---|---|---|
| 1x | 20.848 | 4,28 MB | 0,60 MB |
| 10x | 208.480 | 43,75 MB | 4,03 MB |
| 50x | 1.042.400 | 219,15 MB | 18,91 MB |
| 100x | 2.084.800 | 438,41 MB | 37,84 MB |

> **Catatan:** skala 10x, 50x, dan 100x dibuat dengan **menyalin data 1x** untuk menguji pertumbuhan volume. Sebaran nilainya sama dengan 1x.

### Skema kolom

Keterangan diambil dari nama kolom. Tipe di kolom kedua dipakai ClickHouse; Spark memakai tipe padanannya (`string`, `bigint`, `timestamp`, `int`) di `hdfs_parquet/config.py`.

| Kolom | Tipe ClickHouse | Arti |
|---|---|---|
| `order_id` | String | ID pesanan |
| `total_qty` | Int64 | jumlah barang |
| `total_weight_gr` | Int64 | berat total (gram) |
| `total_returned_qty` | Int64 | jumlah barang dikembalikan |
| `total_diskon` | Int64 | total diskon |
| `product_categories` | String | daftar kategori produk (satu teks) |
| `num_product_categories` | Int64 | jumlah kategori produk |
| `status_pesanan` | LowCardinality(String) | status pesanan |
| `alasan_pembatalan` | LowCardinality(String) | alasan pembatalan |
| `opsi_pengiriman` | LowCardinality(String) | opsi pengiriman |
| `metode_pembayaran` | LowCardinality(String) | metode pembayaran |
| `kota_kabupaten` | LowCardinality(String) | kota atau kabupaten |
| `provinsi` | LowCardinality(String) | provinsi |
| `ongkos_kirim_dibayar_oleh_pembeli` | Int64 | ongkos kirim yang dibayar pembeli |
| `estimasi_potongan_biaya_pengiriman` | Int64 | estimasi potongan biaya pengiriman |
| `total_pembayaran` | Int64 | total pembayaran |
| `perkiraan_ongkos_kirim` | Int64 | perkiraan ongkos kirim |
| `waktu_pesanan_dibuat` | DateTime64(6) | waktu pesanan dibuat |
| `source_file` | LowCardinality(String) | file asal data (jejak asal) |
| `waktu_imputasi` | Int8 | penanda waktu hasil imputasi |

### Analisis 5V

| Dimensi | Kondisi data |
|---|---|
| **Volume** | 20.848 sampai 2.084.800 baris; CSV 4,3 sampai 438 MB |
| **Velocity** | masuk per kelompok (batch), bukan aliran real-time; 2 juta baris dimuat ke ClickHouse dalam 4–6 detik |
| **Variety** | angka, kategori, tanggal, dan teks; dua format file (CSV dan Parquet) |
| **Veracity** | `waktu_imputasi` menandai waktu hasil imputasi, `source_file` mencatat asal data, jumlah baris dicek setiap muat |
| **Value** | menjawab empat pertanyaan bisnis (Q1–Q4) |

---

## 5. Struktur folder

```
C:\Project_BigData\
├── README.md                          <- file ini
├── data\
│   ├── raw\all_months_clean.csv       <- data mentah (opsional; diunggah ke bucket ecom-raw)
│   └── output\skenario\               <- dataset hasil preprocessing (dibaca kedua jalur)
│       ├── dataset_1x.csv   dataset_1x.parquet
│       ├── dataset_10x.csv  dataset_10x.parquet
│       ├── dataset_50x.csv  dataset_50x.parquet
│       ├── dataset_100x.csv dataset_100x.parquet
│       └── skema_kolom.csv  summary_skenario.csv
├── minio_clickhouse\                  <- JALUR A
│   ├── docker-compose.yml             MinIO + ClickHouse
│   ├── config.py                      satu sumber kebenaran: kredensial, skema, penamaan tabel dan object
│   ├── requirements.txt
│   ├── 01_init_minio.py               buat bucket + aktifkan versioning
│   ├── 02_init_clickhouse.py          buat database + 16 tabel
│   ├── 03_upload_to_minio.py          unggah dataset ke MinIO
│   ├── 04_load_clickhouse.py          ingestion S3 Engine -> MergeTree + ukuran storage
│   ├── 05_query_benchmark.py          benchmark penuh + ringkasan + grafik
│   └── results\                       load_metrics.csv, benchmark_detail.csv,
│                                      benchmark_ringkasan.csv, grafik_benchmark.png
└── hdfs_parquet\                      <- JALUR B (pembanding)
    ├── docker-compose.yml             NameNode + DataNode + container Spark
    ├── Dockerfile                     tahap hadoop dan tahap spark
    ├── hadoop.env                     konfigurasi HDFS (replikasi 1)
    ├── config.py                      path HDFS, skema Spark, empat query
    ├── benchmark_hdfs.py              benchmark penuh + ringkasan + grafik
    ├── README_HDFS.md                 penjelasan khusus jalur B
    └── results\                       benchmark_detail.csv, benchmark_ringkasan.csv,
                                       grafik_benchmark.png
```

Folder `data\output\skenario` harus berada **sejajar** dengan `minio_clickhouse` dan `hdfs_parquet` (satu tingkat di atasnya). Pembuatan dataset skenario (preprocessing dan penggandaan data) berada di luar kedua folder jalur; kedua jalur hanya membaca hasilnya.

---

## 6. Prasyarat

- **Docker Desktop** (WSL2 di Windows) dalam keadaan berjalan.
- **Python 3.10+** untuk jalur A (dijalankan di komputer sendiri). Jalur B tidak butuh Python lokal: Python, Java 17, dan PySpark 3.5.3 sudah ada di container Spark.
- **RAM**: disarankan batas memori WSL2 sekitar 4 GB atau lebih. Pada komputer 6 GB, `C:\Users\<nama>\.wslconfig` 

---

## 7. Cara menjalankan jalur A (MinIO + ClickHouse)

Semua perintah di PowerShell, dari folder `minio_clickhouse`.

### Persiapan sekali saja

```powershell
cd C:\Project_BigData\minio_clickhouse
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### Langkah demi langkah

| Langkah | Perintah | Hasil |
|---|---|---|
| 0 | `docker compose up -d` | MinIO (konsol http://localhost:9001, API port 9000) dan ClickHouse (HTTP port 8123) berjalan |
| 1 | `python 01_init_minio.py` | bucket `ecom-raw` (versioning aktif) dan `ecom-processed` dibuat |
| 2 | `python 02_init_clickhouse.py` | database `ecommerce` dan 16 tabel dibuat (tambahkan `--reset` untuk menghapus dan membuat ulang) |
| 3 | `python 03_upload_to_minio.py` | 8 file dataset diunggah ke `ecom-processed/scale=<skala>/dataset.<format>`; data mentah ke `ecom-raw` |
| 4 | `python 04_load_clickhouse.py` | ingestion S3 Engine → MergeTree untuk 8 kombinasi, hasil di `results/load_metrics.csv` |
| 5 | `python 05_query_benchmark.py --repeat 5` | benchmark penuh, hasil di `results/` |

### Kredensial bawaan (hanya untuk lab)

| Layanan | Pengguna | Kata sandi |
|---|---|---|
| MinIO | `minioadmin` | `minioadmin123` |
| ClickHouse | `default` | `ch_pass123` |

### Selesai

```powershell
docker compose stop
```

Jangan `docker compose down -v`: volume `minio_data` dan `ch_data` ikut terhapus.

---

## 8. Cara menjalankan jalur B (HDFS + Spark SQL)

Semua perintah dari folder `hdfs_parquet`. Hentikan dulu jalur A (`docker compose stop` di folder `minio_clickhouse`).

```powershell
cd C:\Project_BigData\hdfs_parquet
docker pull apache/hadoop:3
docker compose up -d --build
```

1. Buka http://localhost:9870. Halaman **Overview** harus menunjukkan **1 Live DataNode**.
2. Pengujian penuh:

   ```powershell
   docker compose exec spark python benchmark_hdfs.py --repeat 5
   ```

3. Setelah selesai: `docker compose stop` (jangan `down -v`).

Data HDFS disimpan di volume Docker (`namenode_data`, `datanode_data`). `docker compose stop` dan `down` menjaga data; `down -v` menghapusnya.

---

## 9. Query yang diuji

Empat query yang sama dijalankan di kedua jalur.

| Kode | Pertanyaan bisnis | Isi query |
|---|---|---|
| **Q1** | Provinsi mana yang pesanan dan omzetnya terbesar? | `GROUP BY provinsi`, hitung pesanan dan jumlahkan `total_pembayaran`, urut omzet menurun |
| **Q2** | Berapa porsi tiap status pesanan? | `GROUP BY status_pesanan`, hitung pesanan dan rata-rata `total_pembayaran` |
| **Q3** | Metode pembayaran apa yang paling sering dipakai? | `GROUP BY metode_pembayaran`, hitung pesanan dan jumlahkan `total_pembayaran` |
| **Q4** | Bagaimana tren bulanan antarwilayah? | `GROUP BY` bulan dan `provinsi`, hitung pesanan dan jumlahkan `total_pembayaran` |

Pada jalur A, query dijalankan ke **dua jenis tabel**: MergeTree (`query_mergetree_Q*`) dan S3 Engine (`query_s3_Q*`), dengan *query cache* dimatikan. Pada jalur B, query dijalankan langsung pada file di HDFS (`query_spark_Q*`).

---

## 10. Metrik pengujian dan cara mengukurnya

Delapan metrik, sama di kedua jalur, dan **CSV serta Parquet diukur terpisah**.

| # | Metrik | Cara mengukur | Satuan |
|---|---|---|---|
| 1 | **Write/Ingestion Time** | durasi unggah file ke MinIO atau HDFS; di jalur A juga durasi ingestion S3 Engine → MergeTree | detik |
| 2 | **Read Time** | durasi membaca seluruh file dari MinIO atau HDFS ke memori | detik |
| 3 | **Query Execution Time** | durasi tiap query Q1–Q4 | detik |
| 4 | **Throughput** | ukuran file atau jumlah baris dibagi waktu | MB/detik, baris/detik |
| 5 | **Storage Size** | ukuran file di MinIO atau HDFS; di jalur A juga ukuran data terkompresi dan tak terkompresi di ClickHouse | MB |
| 6 | **CPU Usage** | rata-rata dan maksimum CPU **seluruh sistem** selama fase | % |
| 7 | **Memory Usage** | RAM **seluruh sistem** terpakai tertinggi selama fase | MB |
| 8 | **Success Rate** | persentase percobaan yang berhasil | % |

Cara kerja pengukuran:

- Waktu diukur dengan `time.perf_counter()` di Python dan dilaporkan sebagai **median** per fase. Median dipilih karena tidak terpengaruh satu dua percobaan yang melonjak sesaat (garbage collection, cache belum hangat, proses lain). Rata-rata ikut tertarik oleh lonjakan itu.
- Query pada grafik "rata-rata Q1–Q4" adalah rata-rata dari median keempat query.
- CPU dan RAM diambil dengan `psutil` di thread terpisah selama fase berjalan (nilai sistem, bukan per proses).
- Jalur A: write, read, dan ingestion diulang `--repeat` kali, tiap query `--runs` kali (tanpa pemanasan). Sebelum tiap ingestion, tabel tujuan dikosongkan (`TRUNCATE`, di luar pengukuran), lalu jumlah baris diverifikasi.
- Jalur B: write dan read diulang `--repeat` kali (file dihapus dulu di luar pengukuran); tiap query punya **1 pemanasan** yang tidak masuk median. Pemanasan tetap dihitung di success rate.
- Jumlah baris hasil muat atau registrasi tabel selalu dicek sama dengan sumbernya.

---


## 11. Hasil lengkap skala 100x

Waktu dalam detik (median). Query = rata-rata median Q1–Q4.

| Pengukuran | CSV | Parquet |
|---|---|---|
| Write ke MinIO | 11,79 | 1,01 |
| Read dari MinIO | 1,61 | 0,15 |
| Ingestion S3 Engine → MergeTree | 6,29 | 4,14 |
| Query MergeTree | 0,136 | 0,139 |
| Query S3 Engine | 1,227 | 0,155 |
| Write ke HDFS | 9,85 | 1,27 |
| Read dari HDFS | 0,571 | 0,084 |
| Query Spark SQL di HDFS | 2,299 | 0,520 |
| Ukuran file | 438,41 MB | 37,84 MB |
| Ukuran di ClickHouse (terkompresi) | 12,47 MB | 12,49 MB |

Tren rata-rata query Q1–Q4 menurut skala:

| Skala | MergeTree CSV | MergeTree Parquet | S3 Engine CSV | S3 Engine Parquet | Spark CSV | Spark Parquet |
|---|---|---|---|---|---|---|
| 1x | 0,059 | 0,059 | 0,068 | 0,067 | 0,476 | 0,260 |
| 10x | 0,064 | 0,064 | 0,249 | 0,071 | 0,504 | 0,241 |
| 50x | 0,090 | 0,085 | 0,609 | 0,118 | 0,987 | 0,390 |
| 100x | 0,136 | 0,139 | 1,227 | 0,155 | 2,299 | 0,520 |

Cara membaca:

- **MergeTree** tidak terpengaruh format sumber, karena datanya sudah disalin dan dikompresi di dalam ClickHouse.
- **S3 Engine dan Spark** sangat terpengaruh format: Parquet jauh lebih cepat karena lebih kecil dan tidak perlu di-parse sebagai teks.
- Pada data sebesar ini, **S3 Engine Parquet (0,155) hampir sama cepat dengan MergeTree (0,139)**. Selisih ClickHouse dengan Spark terutama berasal dari **mesin query**, bukan dari tempat file disimpan.

---
