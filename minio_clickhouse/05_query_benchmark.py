"""Langkah 5: benchmark MinIO + ClickHouse untuk CSV vs Parquet.
Alur : Local -> MinIO (write/read) -> S3 Engine -> MergeTree (ingest) -> query Q1-Q4 di MergeTree dan S3.
Tabel: S3 orders_<format>_<skala> | MergeTree orders_mergetree_<format>_<skala>
Metrik: waktu, throughput, ukuran storage, CPU/RAM sistem, success rate.
Output: results/benchmark_detail.csv, results/benchmark_ringkasan.csv
Grafik: results/grafik_benchmark.png (dibuat otomatis di akhir; butuh matplotlib)
Pakai : python 05_query_benchmark.py [--repeat 3] [--runs 6] [--scales 1x 10x] [--dir PATH] [--no-cpu]"""
import argparse
import csv
import statistics
import threading
import time
from pathlib import Path

import clickhouse_connect
from minio import Minio
import config as C

try:
    import psutil
except ImportError:
    psutil = None

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR.parent / "data" / "output" / "skenario"  # sama seperti 03
RESULT_DIR = BASE_DIR / "results"

QUERIES = {
    "Q1_pesanan_per_provinsi": "SELECT provinsi, count() AS pesanan, sum(total_pembayaran) AS total_bayar "
                               "FROM {table} GROUP BY provinsi ORDER BY total_bayar DESC",
    "Q2_status_pesanan": "SELECT status_pesanan, count() AS pesanan, avg(total_pembayaran) AS rata_bayar "
                         "FROM {table} GROUP BY status_pesanan ORDER BY pesanan DESC",
    "Q3_metode_pembayaran": "SELECT metode_pembayaran, count() AS pesanan, sum(total_pembayaran) AS total_bayar "
                            "FROM {table} GROUP BY metode_pembayaran ORDER BY total_bayar DESC",
    "Q4_tren_bulanan_antarwilayah": "SELECT toStartOfMonth(waktu_pesanan_dibuat) AS bulan, provinsi, count() AS pesanan, "
                                    "sum(total_pembayaran) AS total_bayar FROM {table} "
                                    "GROUP BY bulan, provinsi ORDER BY bulan, total_bayar DESC",
}


class Sampler:
    """Sampling CPU dan RAM sistem di thread terpisah (context manager)."""

    def __init__(self):
        self.samples, self.stop = [], threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        psutil.cpu_percent(interval=None)
        while not self.stop.is_set():
            self.samples.append((psutil.cpu_percent(interval=0.2), psutil.virtual_memory().used / 1e6))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join(timeout=5)

    def summary(self):
        if not self.samples:
            return None, None, None
        cpu, ram = zip(*self.samples)
        return round(statistics.mean(cpu), 2), round(max(cpu), 2), round(max(ram), 2)


def run_phase(records, scale, fmt, phase, fn, rows=None, mb=None, repeat=1, use_cpu=True):
    """Jalankan fn() satu kali, ukur waktu (+CPU/RAM), catat hasil ke records."""
    sampler = Sampler() if use_cpu and psutil else None
    error, ok = "", True
    t0 = time.perf_counter()
    try:
        if sampler:
            sampler.__enter__()
        fn()
    except Exception as e:
        ok, error = False, f"{type(e).__name__}: {e}"[:300]
    finally:
        sec = time.perf_counter() - t0
        if sampler:
            sampler.__exit__()
    cpu_avg, cpu_max, ram_max = sampler.summary() if sampler else (None, None, None)
    rec = {"scale": scale, "format": fmt.upper(), "phase": phase, "repeat": repeat, "seconds": round(sec, 4),
           "rows": rows, "mb": round(mb, 3) if mb is not None else None,
           "rows_per_s": round(rows / sec, 2) if rows is not None and sec > 0 else None,
           "mb_per_s": round(mb / sec, 2) if mb is not None and sec > 0 else None,
           "success": ok, "cpu_avg_pct": cpu_avg, "cpu_max_pct": cpu_max, "mem_max_mb": ram_max, "error": error}
    records.append(rec)
    print(f"[{'OK' if ok else 'GAGAL'}] {scale:>5} | {fmt.upper():>7} | {phase:<45} | {sec:8.3f} detik"
          + (f" | {error}" if error else ""))
    return rec


def count_rows(path, fmt):
    if fmt == "parquet":
        import pyarrow.parquet as pq
        return pq.ParquetFile(path).metadata.num_rows
    with open(path, "r", encoding="utf-8", newline="") as f:
        return max(sum(1 for _ in csv.reader(f)) - 1, 0)


def benchmark_format(ch, mc, records, storage, scale, fmt, repeat, runs, use_cpu):
    local = DATA_DIR / C.local_dataset_name(scale, fmt)
    if not local.is_file():
        raise FileNotFoundError(f"Dataset tidak ditemukan: {local}")
    rows, size = count_rows(local, fmt), local.stat().st_size
    mb, key = size / 1e6, C.processed_object_key(scale, fmt)
    src_name, dst_name = C.table_s3(scale, fmt), C.table_mergetree(scale, fmt)
    src, dst = f"{C.CH_DATABASE}.{src_name}", f"{C.CH_DATABASE}.{dst_name}"
    print(f"\n{'=' * 90}\nDATASET: {scale} | {fmt.upper()} | {rows:,} baris | {mb:.2f} MB\n"
          f"S3: {src_name} | MergeTree: {dst_name}\n{'=' * 90}")
    phase = lambda name, fn, rep, r=rows, m=mb: run_phase(records, scale, fmt, name, fn, r, m, rep, use_cpu)

    def upload():  # write: lokal -> MinIO
        mc.fput_object(C.BUCKET_PROCESSED, key, str(local),
                       content_type="text/csv" if fmt == "csv" else "application/octet-stream")
        if mc.stat_object(C.BUCKET_PROCESSED, key).size != size:
            raise RuntimeError("Ukuran file upload tidak sesuai.")

    def read_all():  # read: MinIO -> memori lokal
        resp, total = mc.get_object(C.BUCKET_PROCESSED, key), 0
        try:
            total = sum(len(c) for c in resp.stream(1024 * 1024))
        finally:
            resp.close()
            resp.release_conn()
        if total != size:
            raise RuntimeError("Ukuran file hasil pembacaan tidak sesuai.")

    for rep in range(1, repeat + 1):
        phase("write_minio", upload, rep)
    for rep in range(1, repeat + 1):
        phase("read_minio", read_all, rep)

    for rep in range(1, repeat + 1):  # ingest: S3 Engine -> MergeTree
        ch.command(f"TRUNCATE TABLE {dst}")  # di luar pengukuran
        rec = phase("ingest_clickhouse", lambda: ch.command(f"INSERT INTO {dst} SELECT * FROM {src}"), rep)
        if rec["success"]:
            try:
                actual = ch.query(f"SELECT count() FROM {dst}").first_row[0]
                if actual != rows:
                    rec["success"], rec["error"] = False, f"Jumlah baris tidak sesuai: {actual} != {rows}"
                    print(f"[GAGAL] Validasi ingestion: {rec['error']}")
            except Exception as e:
                rec["success"], rec["error"] = False, str(e)[:300]

    try:  # ukuran storage
        ch.command(f"OPTIMIZE TABLE {dst} FINAL")
        n, comp, uncomp = (int(x or 0) for x in ch.query(
            "SELECT sum(rows), sum(data_compressed_bytes), sum(data_uncompressed_bytes) FROM system.parts "
            "WHERE database=%(d)s AND table=%(t)s AND active",
            parameters={"d": C.CH_DATABASE, "t": dst_name}).first_row)
        minio_size = mc.stat_object(C.BUCKET_PROCESSED, key).size
        storage.append({"scale": scale, "format": fmt.upper(), "rows": n,
                        "minio_source_mb": round(minio_size / 1e6, 3),
                        "clickhouse_compressed_mb": round(comp / 1e6, 3),
                        "clickhouse_uncompressed_mb": round(uncomp / 1e6, 3)})
        print(f"[STORAGE] MinIO {minio_size / 1e6:.2f} MB | CH compressed {comp / 1e6:.2f} MB | "
              f"CH uncompressed {uncomp / 1e6:.2f} MB")
    except Exception as e:
        print(f"[GAGAL] Storage metrics: {e}")

    for source_name, table in (("mergetree", dst), ("s3", src)):  # query Q1-Q4
        for qname, sql in QUERIES.items():
            q = sql.format(table=table)
            for run in range(1, runs + 1):
                run_phase(records, scale, fmt, f"query_{source_name}_{qname}",
                          lambda q=q: ch.query(q, settings={"use_query_cache": 0}).result_rows,
                          repeat=run, use_cpu=use_cpu)


def create_summary(records, storage):
    import pandas as pd
    df = pd.DataFrame(records)
    if df.empty:
        return df
    s = df.groupby(["scale", "format", "phase"], dropna=False).agg(
        percobaan=("success", "count"), berhasil=("success", "sum"), detik_median=("seconds", "median"),
        mb_per_s_median=("mb_per_s", "median"), rows_per_s_median=("rows_per_s", "median"),
        cpu_avg_pct=("cpu_avg_pct", "mean"), cpu_max_pct=("cpu_max_pct", "max"),
        mem_max_mb=("mem_max_mb", "max")).reset_index()
    s["success_rate_pct"] = (s["berhasil"] / s["percobaan"] * 100).round(2)
    if storage:
        s = s.merge(pd.DataFrame(storage), on=["scale", "format"], how="left")
    s["_o"] = s["scale"].map({sc: i for i, sc in enumerate(C.SCALES)})
    return s.sort_values(["_o", "format", "phase"]).drop(columns="_o").round(3)


# ============================================================
# 8. GRAFIK (results/grafik_benchmark.png)
# ============================================================

COLOR = {"PARQUET": "#257de0", "CSV": "#f47230"}  # warna mengikuti format (tetap di semua panel)
FORMATS = ["PARQUET", "CSV"]
INK, SUB, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
QUERY_LABEL = {"Q1": "Q1 per provinsi", "Q2": "Q2 per status", "Q3": "Q3 metode bayar", "Q4": "Q4 tren bulanan"}


def fmt_num(v):
    return f"{v:.0f}" if v >= 100 else f"{v:.1f}" if v >= 10 else f"{v:.2f}" if v >= 1 else f"{v:.3f}"


def style(ax, title, ylabel, xlabel=None):
    ax.set_title(title, loc="left", fontsize=11, fontweight="bold", color=INK, pad=12)
    ax.set_ylabel(ylabel, fontsize=9)
    if xlabel:
        ax.set_xlabel(xlabel, fontsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0, labelsize=9)


def grouped_bars(ax, groups, series, label_fmt=fmt_num, label_size=7.5, min_frac=0.0):
    """series: [(warna, hatch, [nilai per grup])]; nilai ditulis di atas batang (aturan relief kontras)."""
    n, width = len(series), 0.8 / len(series)
    top = max((v for _, _, vals in series for v in vals if v == v), default=1)
    for i, (color, hatch, vals) in enumerate(series):
        xs = [g + (i - (n - 1) / 2) * width for g in range(len(groups))]
        ax.bar(xs, vals, width * 0.92, color=color, edgecolor="white", linewidth=0, hatch=hatch or None)
        for x, v in zip(xs, vals):
            if v == v and v >= top * min_frac:
                ax.text(x, v + top * 0.015, label_fmt(v), ha="center", va="bottom", fontsize=label_size, color=INK)
    ax.set_xticks(range(len(groups)), groups)
    ax.set_ylim(0, top * 1.16)


def make_chart(csv_path, out_path):
    """Buat grafik_benchmark.png dari benchmark_ringkasan.csv (CSV vs Parquet, 8 metrik pengujian)."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    import pandas as pd
    plt.rcParams.update({"font.family": "DejaVu Sans", "axes.facecolor": SURFACE, "figure.facecolor": SURFACE,
                         "axes.edgecolor": GRID, "axes.labelcolor": SUB, "xtick.color": SUB, "ytick.color": SUB,
                         "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
                         "hatch.linewidth": 1.2})

    df = pd.read_csv(csv_path)
    scales = [s for s in ["1x", "10x", "50x", "100x"] if s in set(df["scale"])]
    big = scales[-1]

    def get(fmt, scale, phase, col, how="first", prefix=False):
        d = df[(df["format"] == fmt) & (df["scale"] == scale)]
        d = d[d["phase"].str.startswith(phase)] if prefix else d[d["phase"] == phase]
        s = d[col].dropna()
        if not len(s):
            return float("nan")
        return s.iloc[0] if how == "first" else getattr(s, how)()

    def per_scale(fmt, phase, col, how="first", prefix=False):
        return [get(fmt, s, phase, col, how, prefix) for s in scales]

    def all_phases(fmt, col, how):
        return [getattr(df[(df["format"] == fmt) & (df["scale"] == s)][col].dropna(), how)() for s in scales]

    fig, axes = plt.subplots(4, 3, figsize=(18, 20))
    fig.subplots_adjust(left=0.06, right=0.97, top=0.885, bottom=0.085, hspace=0.42, wspace=0.26)
    ax = axes.flatten()

    # 1-3. Write / Ingestion / Read Time
    for k, (phase, title) in enumerate([("write_minio", "1. Write Time: unggah file ke MinIO"),
                                        ("ingest_clickhouse", "2. Ingestion Time: S3 Engine → MergeTree"),
                                        ("read_minio", "3. Read Time: baca file dari MinIO")]):
        grouped_bars(ax[k], scales, [(COLOR[f], None, per_scale(f, phase, "detik_median")) for f in FORMATS])
        style(ax[k], title, "detik (median)", "skenario data")

    # 4. Query Execution Time: rata-rata Q1-Q4, MergeTree vs S3
    a = ax[3]
    for f in FORMATS:
        for eng, ls, mk in (("mergetree", "-", "o"), ("s3", "--", "s")):
            ys = per_scale(f, f"query_{eng}_", "detik_median", "mean", prefix=True)
            a.plot(scales, ys, color=COLOR[f], linestyle=ls, marker=mk, markersize=6, linewidth=2,
                   markeredgecolor="white", markeredgewidth=1.2)
            if ys[-1] > 0.5:  # garis lain berhimpit di bawah 0,2 detik; nilai persisnya ada di 4b
                a.annotate(fmt_num(ys[-1]), (len(scales) - 1, ys[-1]), xytext=(7, 0), textcoords="offset points",
                           fontsize=8, color=INK, va="center")
    a.set_xlim(-0.2, len(scales) - 0.65)
    a.set_ylim(bottom=0)
    style(a, "4a. Query Execution Time (rata-rata Q1–Q4)", "detik (median)", "skenario data")
    a.legend(handles=[Line2D([], [], color=SUB, linestyle="-", marker="o", label="MergeTree"),
                      Line2D([], [], color=SUB, linestyle="--", marker="s", label="S3 Engine")],
             loc="upper left", frameon=False, fontsize=9)

    # 4b. Query per Q pada skala terbesar: MergeTree (solid) vs S3 (arsir)
    qs = ["Q1", "Q2", "Q3", "Q4"]
    def q_vals(f, eng):
        return [get(f, big, f"query_{eng}_{q}_", "detik_median", prefix=True) for q in qs]
    grouped_bars(ax[4], [QUERY_LABEL[q] for q in qs],
                 [(COLOR[f], h, q_vals(f, e)) for e, h in (("mergetree", None), ("s3", "////")) for f in FORMATS],
                 label_fmt=lambda v: f"{v:.2f}", label_size=6.5)
    style(ax[4], f"4b. Query Execution Time per query (skala {big})", "detik (median)")
    ax[4].legend(handles=[Patch(facecolor=SUB, label="MergeTree"), Patch(facecolor=SUB, hatch="////", edgecolor="white", label="S3 Engine")],
                 loc="upper left", frameon=False, fontsize=9)

    # 5. Throughput (baris/detik) pada skala terbesar
    phases = [("write_minio", "Write"), ("read_minio", "Read"), ("ingest_clickhouse", "Ingestion")]
    grouped_bars(ax[5], [p[1] for p in phases],
                 [(COLOR[f], None, [get(f, big, p, "rows_per_s_median") / 1e6 for p, _ in phases]) for f in FORMATS])
    style(ax[5], f"5. Throughput (skala {big})", "juta baris/detik (median)")

    # 6a-6b. Storage size: file di MinIO dan tabel MergeTree terkompresi di ClickHouse
    for k, (col, title) in enumerate([("minio_source_mb", "6a. Storage Size: file di MinIO"),
                                      ("clickhouse_compressed_mb", "6b. Storage Size: ClickHouse (terkompresi)")], start=6):
        grouped_bars(ax[k], scales, [(COLOR[f], None, per_scale(f, "ingest_clickhouse", col)) for f in FORMATS])
        style(ax[k], title, "MB", "skenario data")

    # 7a-7b. CPU rata-rata / maksimum seluruh operasi per skala (CSV label di atas, Parquet di bawah)
    for k, (col, how, title) in enumerate([("cpu_avg_pct", "mean", "7a. CPU Usage: rata-rata"),
                                           ("cpu_max_pct", "max", "7b. CPU Usage: maksimum")], start=8):
        a = ax[k]
        for f in FORMATS:
            ys = all_phases(f, col, how)
            a.plot(scales, ys, color=COLOR[f], marker="o", markersize=6, linewidth=2, markeredgecolor="white", markeredgewidth=1.2)
            for x, y in enumerate(ys):
                a.annotate(fmt_num(y), (x, y), xytext=(0, 8 if f == "CSV" else -14), textcoords="offset points",
                           ha="center", fontsize=7.5, color=INK)
        a.set_ylim(0, 115)
        style(a, title, "% CPU sistem (0–100)", "skenario data")

    # 8. Memory: RAM puncak seluruh operasi per skala
    grouped_bars(ax[10], scales, [(COLOR[f], None, all_phases(f, "mem_max_mb", "max")) for f in FORMATS],
                 label_fmt=lambda v: f"{v:,.0f}", label_size=7)
    style(ax[10], "8. Memory Usage: RAM puncak", "MB (seluruh sistem)", "skenario data")

    # 9. Success rate (semua operasi dan query)
    rates = {f: [df[(df["format"] == f) & (df["scale"] == s)]["berhasil"].sum() /
                 df[(df["format"] == f) & (df["scale"] == s)]["percobaan"].sum() * 100 for s in scales] for f in FORMATS}
    grouped_bars(ax[11], scales, [(COLOR[f], None, rates[f]) for f in FORMATS], label_fmt=lambda v: f"{v:.0f}%")
    ax[11].set_ylim(0, 112)
    style(ax[11], "9. Success Rate (semua operasi dan query)", "% berhasil", "skenario data")

    # Judul + legenda format (identitas warna)
    fig.text(0.06, 0.965, "Hasil Benchmark MinIO + ClickHouse: Parquet vs CSV", fontsize=21, fontweight="bold", color=INK)
    fig.text(0.06, 0.945, f"Data transaksi e-commerce Indonesia, skenario {' / '.join(scales)}. Semua sumbu linear, mulai dari nol.",
             fontsize=11, color=SUB)
    fig.legend(handles=[Patch(facecolor=COLOR[f], label=f.capitalize() if f == "PARQUET" else f) for f in FORMATS],
               loc="upper left", bbox_to_anchor=(0.06, 0.93), ncol=2, frameon=False, fontsize=11)
    fig.text(0.06, 0.012,
             "Metode: waktu dihitung di Python (time.perf_counter), median per fase; query = rata-rata median Q1–Q4 (4b: per query).  "
             "Throughput = baris/detik (MB/s ada di CSV ringkasan).\n"
             "Storage = ukuran file di MinIO dan ukuran terkompresi tabel MergeTree.  CPU/RAM = seluruh sistem (psutil), rata-rata/puncak atas semua operasi "
             "per skala.  Success rate = operasi berhasil / seluruh percobaan.\n"
             "Diuji di satu komputer lewat localhost (tanpa latensi jaringan). Data 10x–100x hasil replikasi, sehingga kompresinya lebih baik dari data asli.",
             fontsize=8.5, color=SUB, linespacing=1.6)

    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    print(f"Grafik   : {out_path}")


def main():
    global DATA_DIR
    ap = argparse.ArgumentParser(description="Benchmark MinIO dan ClickHouse untuk CSV vs Parquet")
    ap.add_argument("--repeat", type=int, default=3, help="Pengulangan upload, read, ingestion")
    ap.add_argument("--runs", type=int, default=6, help="Pengulangan tiap query")
    ap.add_argument("--scales", nargs="*", default=C.SCALES, help="Skala yang diuji")
    ap.add_argument("--dir", type=Path, default=DATA_DIR, help="Folder dataset")
    ap.add_argument("--no-cpu", action="store_true", help="Nonaktifkan pengukuran CPU/RAM")
    a = ap.parse_args()

    if a.repeat < 1 or a.runs < 1:
        raise SystemExit("--repeat dan --runs minimal 1.")
    if not a.scales or any(s not in C.SCALES for s in a.scales):
        raise SystemExit(f"Skala tidak valid: {a.scales}. Pilihan: {C.SCALES}")
    DATA_DIR = a.dir.resolve()
    missing = [str(DATA_DIR / C.local_dataset_name(s, f)) for s in a.scales for f in C.FILE_FORMATS
               if not (DATA_DIR / C.local_dataset_name(s, f)).is_file()]
    if missing:
        raise SystemExit("[!] Dataset tidak ditemukan:\n" + "\n".join(f"    - {m}" for m in missing))

    use_cpu = not a.no_cpu
    if use_cpu and psutil is None:
        print("[!] psutil belum terpasang (pip install psutil). CPU/RAM dinonaktifkan.")
        use_cpu = False

    mc = Minio(C.MINIO_ENDPOINT, access_key=C.MINIO_ACCESS_KEY, secret_key=C.MINIO_SECRET_KEY, secure=C.MINIO_SECURE)
    if not mc.bucket_exists(C.BUCKET_PROCESSED):
        raise RuntimeError(f"Bucket tidak ditemukan: {C.BUCKET_PROCESSED}")
    ch = clickhouse_connect.get_client(host=C.CH_HOST, port=C.CH_PORT, username=C.CH_USER,
                                       password=C.CH_PASSWORD, database=C.CH_DATABASE)
    print(f"BENCHMARK MINIO + CLICKHOUSE | CSV vs PARQUET | skala {a.scales} | repeat {a.repeat} | "
          f"runs {a.runs} | CPU/RAM {'aktif' if use_cpu else 'nonaktif'}")

    records, storage = [], []
    try:
        for scale in a.scales:
            for fmt in C.FILE_FORMATS:
                benchmark_format(ch, mc, records, storage, scale, fmt, a.repeat, a.runs, use_cpu)
    finally:
        ch.close()

    import pandas as pd
    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    detail, ringkas = RESULT_DIR / "benchmark_detail.csv", RESULT_DIR / "benchmark_ringkasan.csv"
    df = pd.DataFrame(records)
    df.to_csv(detail, index=False, encoding="utf-8-sig")
    create_summary(records, storage).to_csv(ringkas, index=False, encoding="utf-8-sig")
    if not df.empty:
        ok = int(df["success"].sum())
        print(f"\nTotal {len(df)} | Berhasil {ok} | Gagal {len(df) - ok} | Success rate {ok / len(df) * 100:.2f}%")
    print(f"Detail   : {detail}\nRingkasan: {ringkas}")
    try:
        make_chart(ringkas, RESULT_DIR / "grafik_benchmark.png")
    except Exception as e:  # grafik opsional; CSV hasil sudah tersimpan
        print(f"[!] Grafik tidak dibuat: {e} (pip install matplotlib)")


if __name__ == "__main__":
    main()