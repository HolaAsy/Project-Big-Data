"""Benchmark jalur B: HDFS + Spark SQL, CSV vs Parquet (pembanding jalur A: MinIO + ClickHouse).
Alur  : Lokal -> HDFS (write) -> baca dari HDFS (read) -> Spark SQL Q1-Q4 langsung pada file di HDFS.
        Tidak ada langkah ingestion: Spark membaca file CSV/Parquet di HDFS apa adanya (tabel sementara orders_<format>_<skala>).
Data  : SEMUA file di data/output/skenario (di container: /data): dataset_{1x,10x,50x,100x}.{csv,parquet} + file pendukung.
Metrik: Write Time, Read Time, Query Execution Time, Throughput (MB/s, baris/s), Storage Size, CPU, Memori, Success rate.
Output: results/benchmark_detail.csv, results/benchmark_ringkasan.csv, results/grafik_benchmark.png
        (nama dan kolom sama dengan jalur A, supaya kedua teknologi bisa dibandingkan).
Pakai : docker compose exec spark python benchmark_hdfs.py [--repeat 5] [--runs 6] [--warmup 1] [--scales 1x 10x]
                                                           [--memori 2g] [--no-cpu] [--grafik-saja]"""
import argparse
import os
import statistics
import threading
import time
from pathlib import Path

import config as C

RESULT_DIR = Path(__file__).resolve().parent / "results"
FORMATS = [f.upper() for f in C.FILE_FORMATS]  # ["CSV", "PARQUET"]
COLUMNS = ["scale", "format", "phase", "percobaan", "berhasil", "detik_median", "mb_per_s_median", "rows_per_s_median",
           "cpu_avg_pct", "cpu_max_pct", "mem_max_mb", "success_rate_pct", "rows", "hdfs_file_mb", "hdfs_ruang_terpakai_mb"]


# ---------------------------------------------------------------------------------- pengukur CPU/RAM
class Sampler:
    """Sampling CPU (% total semua core, 0-100) dan RAM terpakai (MB) seluruh sistem (NameNode + DataNode + Spark)."""

    def __init__(self):
        self.samples, self.stop = [], threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        import psutil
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


def run_phase(records, scale, fmt, phase, fn, rows=None, mb=None, repeat=1, run_type="ukur", verify=None,
              setup=None, use_cpu=True):
    """Jalankan fn() sekali dan ukur waktunya. setup (sebelum) dan verify (sesudah) TIDAK dihitung. Kegagalan dicatat."""
    ok, error = True, ""
    try:
        if setup:
            setup()
    except Exception as e:  # noqa: BLE001
        ok, error = False, f"setup: {type(e).__name__}: {e}"[:300]
    sampler = Sampler() if use_cpu and ok else None
    sec = 0.0
    if ok:
        try:
            if sampler:
                sampler.__enter__()
            t0 = time.perf_counter()
            try:
                fn()
            finally:
                sec = time.perf_counter() - t0
                if sampler:
                    sampler.__exit__()
        except Exception as e:  # noqa: BLE001
            ok, error = False, f"{type(e).__name__}: {e}"[:300]
    if ok and verify:
        try:
            verify()
        except Exception as e:  # noqa: BLE001
            ok, error = False, f"verifikasi: {e}"[:300]
    cpu_avg, cpu_max, ram_max = sampler.summary() if sampler else (None, None, None)
    records.append({"scale": scale, "format": fmt, "phase": phase, "repeat": repeat, "run_type": run_type,
                    "seconds": round(sec, 4), "rows": rows, "mb": round(mb, 3) if mb is not None else None,
                    "rows_per_s": round(rows / sec, 2) if rows and sec > 0 else None,
                    "mb_per_s": round(mb / sec, 2) if mb and sec > 0 else None,
                    "success": ok, "cpu_avg_pct": cpu_avg, "cpu_max_pct": cpu_max, "mem_max_mb": ram_max, "error": error})
    tag = "" if run_type == "ukur" else f" ({run_type})"
    print(f"[{'OK' if ok else 'GAGAL'}] {scale:>5} | {fmt:>7} | {phase + tag:<48} | {sec:8.3f} detik"
          + (f" | {error}" if error else ""))


# ---------------------------------------------------------------------------------- HDFS dan Spark
class Hdfs:
    """Operasi HDFS lewat Hadoop FileSystem (JVM milik Spark)."""

    def __init__(self, spark):
        self.j = spark._jvm
        self.P = self.j.org.apache.hadoop.fs.Path
        self.fs = self.j.org.apache.hadoop.fs.FileSystem.get(self.j.java.net.URI.create(C.HDFS_URL),
                                                             spark._jsc.hadoopConfiguration())

    def mkdirs(self, p): self.fs.mkdirs(self.P(p))
    def delete(self, p): self.fs.delete(self.P(p), True)
    def upload(self, local, p): self.fs.copyFromLocalFile(False, True, self.P(str(local)), self.P(p))
    def size(self, p): return self.fs.getFileStatus(self.P(p)).getLen()
    def space(self, p): return self.fs.getContentSummary(self.P(p)).getSpaceConsumed()  # termasuk replikasi

    def read_all(self, p):  # baca sampai habis, data dibuang
        out = self.j.java.io.OutputStream.nullOutputStream()
        self.j.org.apache.hadoop.io.IOUtils.copyBytes(self.fs.open(self.P(p)), out, 1048576, True)


class SparkSql:
    """Spark SQL: file di HDFS didaftarkan sebagai tabel sementara, lalu di-query."""

    def __init__(self, spark): self.spark = spark

    def daftar(self, path, fmt, view):
        url = f"{C.HDFS_URL}{path}"
        if fmt == "parquet":
            df = self.spark.read.parquet(url)
        else:  # CSV dibaca sebagai teks lalu di-CAST per NAMA kolom (tidak bergantung urutan kolom di file)
            df = self.spark.read.option("header", "true").csv(url).selectExpr(
                *[f"CAST(`{c}` AS {t}) AS `{c}`" for c, t in C.SCHEMA.items()])
        df.createOrReplaceTempView(view)

    def jumlah(self, view): return self.spark.sql(f"SELECT count(*) FROM {view}").collect()[0][0]
    def jalankan(self, sql): return self.spark.sql(sql).collect()


def buat_spark(memori):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[*]").appName("benchmark-hdfs")
             .config("spark.driver.memory", memori).config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")        # data kecil: 200 partisi bawaan hanya menambah beban
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.hadoop.dfs.replication", "1")        # 1 DataNode: replikasi 1 supaya ukuran jujur
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def tunggu_hdfs(hdfs, batas_detik=120):
    """NameNode butuh beberapa detik setelah start (safe mode) sebelum bisa ditulis."""
    mulai = time.time()
    while True:
        try:
            hdfs.mkdirs(C.HDFS_ROOT)
            return
        except Exception as e:  # noqa: BLE001
            if "AccessControlException" in str(e) or "Permission denied" in str(e):
                raise SystemExit(f"HDFS menolak izin tulis: {str(e)[:300]}\nPastikan HADOOP_USER_NAME=hadoop.")
            if time.time() - mulai > batas_detik:
                raise SystemExit(f"HDFS tidak siap setelah {batas_detik} detik: {str(e)[:300]}")
            print("  menunggu HDFS siap ...")
            time.sleep(3)


# ---------------------------------------------------------------------------------- satu skala x satu format
def benchmark_format(hdfs, sq, records, storage, scale, fmt, rows, a, use_cpu):
    local, hpath = C.local_file(a.dir, scale, fmt.lower()), C.hdfs_path(scale, fmt.lower())
    size = local.stat().st_size
    mb, view = size / 1e6, C.view_name(scale, fmt.lower())
    print(f"\n{'=' * 90}\nDATASET: {scale} | {fmt} | {rows:,} baris | {mb:.2f} MB\nHDFS: {hpath} | tabel Spark: {view}\n{'=' * 90}")

    def cek_unggah():
        if hdfs.size(hpath) != size:
            raise RuntimeError(f"ukuran di HDFS {hdfs.size(hpath)} != {size}")

    for rep in range(1, a.repeat + 1):  # write: file dihapus dulu (di luar pengukuran) agar tiap tulis = file baru
        run_phase(records, scale, fmt, "write_hdfs", lambda: hdfs.upload(local, hpath), rows, mb, rep,
                  verify=cek_unggah, setup=lambda: hdfs.delete(hpath), use_cpu=use_cpu)
    for rep in range(1, a.repeat + 1):
        run_phase(records, scale, fmt, "read_hdfs", lambda: hdfs.read_all(hpath), rows, mb, rep, use_cpu=use_cpu)

    try:  # ukuran penyimpanan di HDFS
        storage[(scale, fmt)] = {"hdfs_file_mb": round(hdfs.size(hpath) / 1e6, 3),
                                 "hdfs_ruang_terpakai_mb": round(hdfs.space(hpath) / 1e6, 3)}
        print(f"[STORAGE] file di HDFS {storage[(scale, fmt)]['hdfs_file_mb']:.2f} MB | "
              f"ruang terpakai (+replikasi) {storage[(scale, fmt)]['hdfs_ruang_terpakai_mb']:.2f} MB")
    except Exception as e:  # noqa: BLE001
        print(f"[GAGAL] Storage metrics: {e}")

    def cek_baris():
        n = sq.jumlah(view)
        if n != rows:
            raise RuntimeError(f"jumlah baris {n} != {rows}")
    run_phase(records, scale, fmt, "registrasi_tabel", lambda: sq.daftar(hpath, fmt.lower(), view), rows, repeat=1,
              verify=cek_baris, use_cpu=use_cpu)

    for qname, sql in C.QUERIES.items():  # pemanasan dulu (tidak masuk median), lalu --runs eksekusi terukur
        q, fase = sql.format(t=view), f"query_spark_{qname}"
        for i in range(a.warmup):
            run_phase(records, scale, fmt, fase, lambda: sq.jalankan(q), repeat=-(i + 1), run_type="warmup", use_cpu=use_cpu)
        for i in range(1, a.runs + 1):
            run_phase(records, scale, fmt, fase, lambda: sq.jalankan(q), repeat=i, use_cpu=use_cpu)


# ---------------------------------------------------------------------------------- ringkasan
def buat_ringkasan(records, storage):
    """Satu baris per skala, format, fase. Success rate = semua percobaan (termasuk pemanasan);
    statistik performa = hanya percobaan berhasil yang bukan pemanasan."""
    import pandas as pd
    df = pd.DataFrame(records)
    if df.empty:
        return pd.DataFrame(columns=COLUMNS)
    keys = ["scale", "format", "phase"]
    out = df.groupby(keys).agg(percobaan=("success", "size"), berhasil=("success", "sum"), rows=("rows", "max")).reset_index()
    out["success_rate_pct"] = (out["berhasil"] / out["percobaan"] * 100).round(2)
    ok = df[df["success"] & (df["run_type"] != "warmup")]
    med = ok.groupby(keys).agg(detik_median=("seconds", "median"), mb_per_s_median=("mb_per_s", "median"),
                               rows_per_s_median=("rows_per_s", "median"), cpu_avg_pct=("cpu_avg_pct", "mean"),
                               cpu_max_pct=("cpu_max_pct", "max"), mem_max_mb=("mem_max_mb", "max")).reset_index()
    s = out.merge(med, on=keys, how="left")
    st = pd.DataFrame([{"scale": k[0], "format": k[1], **v} for k, v in storage.items()],
                      columns=["scale", "format", "hdfs_file_mb", "hdfs_ruang_terpakai_mb"])
    s = s.merge(st, on=["scale", "format"], how="left")
    s["_o"] = s["scale"].map({sc: i for i, sc in enumerate(C.SCALES + ["meta"])})
    return s.sort_values(["_o", "format", "phase"]).drop(columns="_o")[COLUMNS].round(3).reset_index(drop=True)


# ---------------------------------------------------------------------------------- grafik
def buat_grafik(csv_path, out_path):
    """grafik_benchmark.png dari benchmark_ringkasan.csv: CSV vs Parquet untuk 8 metrik pengujian."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import pandas as pd
    color = {"PARQUET": "#257de0", "CSV": "#f47230"}  # warna mengikuti format, sama dengan grafik jalur A
    fmts = ["PARQUET", "CSV"]
    INK, SUB, GRID, SURF = "#191919", "#666666", "#e6e6e6", "#ffffff"
    qlabel = {"Q1": "Q1 per provinsi", "Q2": "Q2 per status", "Q3": "Q3 metode bayar", "Q4": "Q4 tren bulanan"}
    plt.rcParams.update({"font.family": "DejaVu Sans", "axes.facecolor": SURF, "figure.facecolor": SURF,
                         "axes.edgecolor": GRID, "axes.labelcolor": SUB, "xtick.color": SUB, "ytick.color": SUB,
                         "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False})
    df = pd.read_csv(csv_path)
    scales = [s for s in C.SCALES if s in set(df["scale"])]
    big = scales[-1]

    def num(v): return f"{v:.0f}" if v >= 100 else f"{v:.1f}" if v >= 10 else f"{v:.2f}" if v >= 1 else f"{v:.3f}"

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

    def style(ax, title, ylabel, xlabel=None):
        ax.set_title(title, loc="left", fontsize=11, fontweight="bold", color=INK, pad=12)
        ax.set_ylabel(ylabel, fontsize=9)
        if xlabel:
            ax.set_xlabel(xlabel, fontsize=9)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.tick_params(length=0, labelsize=9)

    def bars(ax, groups, series, fmt_fn=num, size=7.5):
        n, w = len(series), 0.8 / len(series)
        top = max((v for _, vals in series for v in vals if v == v), default=1)
        top = top if top > 0 else 1
        for i, (c, vals) in enumerate(series):
            xs = [g + (i - (n - 1) / 2) * w for g in range(len(groups))]
            ax.bar(xs, vals, w * 0.92, color=c, linewidth=0)
            for x, v in zip(xs, vals):
                if v == v:
                    ax.text(x, v + top * 0.015, fmt_fn(v), ha="center", va="bottom", fontsize=size, color=INK)
        ax.set_xticks(range(len(groups)), groups)
        ax.set_ylim(0, top * 1.16)

    def lines(ax, series, fmt_fn=num):  # CSV label di atas titik, Parquet di bawah
        for f, ys in series:
            ax.plot(scales, ys, color=color[f], marker="o", markersize=6, linewidth=2, markeredgecolor="white", markeredgewidth=1.2)
            for x, y in enumerate(ys):
                if y == y:
                    ax.annotate(fmt_fn(y), (x, y), xytext=(0, 8 if f == "CSV" else -14), textcoords="offset points",
                                ha="center", fontsize=7.5, color=INK)

    fig, axes = plt.subplots(4, 3, figsize=(18, 20))
    fig.subplots_adjust(left=0.06, right=0.97, top=0.885, bottom=0.04, hspace=0.42, wspace=0.26)
    ax = axes.flatten()
    xl = "skenario data"

    for k, (phase, title) in enumerate([("write_hdfs", "1. Write Time: unggah file ke HDFS"), ("read_hdfs", "2. Read Time: baca file dari HDFS")]):
        bars(ax[k], scales, [(color[f], per_scale(f, phase, "detik_median")) for f in fmts])
        style(ax[k], title, "detik (median)", xl)

    lines(ax[2], [(f, per_scale(f, "query_spark_", "detik_median", "mean", True)) for f in fmts])  # 4a: rata-rata Q1-Q4
    top = ax[2].get_ylim()[1]
    ax[2].set_ylim(-top * 0.08, top * 1.1)  # sedikit ruang di bawah nol agar label nilai kecil tidak menimpa sumbu x
    style(ax[2], "3a. Query Execution Time (rata-rata Q1–Q4, Spark SQL)", "detik (median)", xl)

    qs = ["Q1", "Q2", "Q3", "Q4"]  # 3b: per query pada skala terbesar
    bars(ax[3], [qlabel[q] for q in qs],
         [(color[f], [get(f, big, f"query_spark_{q}_", "detik_median", prefix=True) for q in qs]) for f in fmts])
    style(ax[3], f"3b. Query Execution Time per query (skala {big})", "detik (median)")

    for k, (col, scale_div, title, yl) in enumerate([("mb_per_s_median", 1, f"4a. Throughput MB/detik (skala {big})", "MB/detik (median)"),
                                                     ("rows_per_s_median", 1e6, f"4b. Throughput baris/detik (skala {big})", "juta baris/detik (median)")], start=4):
        bars(ax[k], ["Write", "Read"], [(color[f], [get(f, big, p, col) / scale_div for p in ("write_hdfs", "read_hdfs")]) for f in fmts])
        style(ax[k], title, yl)

    bars(ax[6], scales, [(color[f], per_scale(f, "write_hdfs", "hdfs_file_mb")) for f in fmts], size=7)
    style(ax[6], "5. Storage Size: file di HDFS", "MB", xl)

    for k, (col, how, title) in enumerate([("cpu_avg_pct", "mean", "6a. CPU Usage: rata-rata"), ("cpu_max_pct", "max", "6b. CPU Usage: maksimum")], start=7):
        lines(ax[k], [(f, all_phases(f, col, how)) for f in fmts])
        ax[k].set_ylim(0, 115)
        style(ax[k], title, "% CPU sistem (0–100)", xl)

    bars(ax[9], scales, [(color[f], all_phases(f, "mem_max_mb", "max")) for f in fmts], lambda v: f"{v:,.0f}", 7)
    style(ax[9], "7. Memory Usage: RAM puncak", "MB (seluruh sistem)", xl)

    rate = {f: [df[(df["format"] == f) & (df["scale"] == s)]["berhasil"].sum() /
                df[(df["format"] == f) & (df["scale"] == s)]["percobaan"].sum() * 100 for s in scales] for f in fmts}
    bars(ax[10], scales, [(color[f], rate[f]) for f in fmts], lambda v: f"{v:.0f}%")
    ax[10].set_ylim(0, 112)
    style(ax[10], "8. Success Rate (semua operasi dan query)", "% berhasil", xl)

    ax[11].axis("off")
    ax[11].text(0, 1, "Cara membaca\n\n• Waktu = median percobaan (time.perf_counter di Python).\n"
                "• Query = Spark SQL langsung pada file di HDFS; tiap query\n  membaca ulang file (tanpa cache). Pemanasan tidak dihitung.\n"
                "• Throughput: MB/s dihitung dari ukuran file (CSV lebih besar,\n  jadi MB/s-nya terlihat lebih tinggi); baris/s lebih adil.\n"
                "• Tidak ada ingestion: Spark membaca CSV/Parquet langsung.\n• CPU/RAM = seluruh sistem (psutil).",
                va="top", ha="left", fontsize=9.5, color=SUB, linespacing=1.5)

    fig.text(0.06, 0.965, "Hasil Benchmark HDFS + Spark SQL: Parquet vs CSV", fontsize=21, fontweight="bold", color=INK)
    fig.text(0.06, 0.945, f"Data transaksi e-commerce Indonesia, skenario {' / '.join(scales)}. Semua sumbu linear.", fontsize=11, color=SUB)
    from matplotlib.patches import Patch
    fig.legend(handles=[Patch(facecolor=color[f], label="Parquet" if f == "PARQUET" else "CSV") for f in fmts],
               loc="upper left", bbox_to_anchor=(0.06, 0.93), ncol=2, frameon=False, fontsize=11)
    fig.text(0.06, 0.012, "Diuji di satu komputer (1 NameNode + 1 DataNode, replikasi 1) lewat localhost: tanpa latensi jaringan. "
             "Data 10x–100x hasil replikasi, sehingga kompresi Parquet lebih baik dari data asli.", fontsize=8.5, color=SUB)
    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    print(f"Grafik   : {out_path}")


# ---------------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="Benchmark HDFS + Spark SQL untuk CSV vs Parquet")
    ap.add_argument("--repeat", type=int, default=5, help="Pengulangan write dan read")
    ap.add_argument("--runs", type=int, default=6, help="Eksekusi terukur per query")
    ap.add_argument("--warmup", type=int, default=1, help="Eksekusi pemanasan per query (tidak masuk median)")
    ap.add_argument("--dir", type=Path, default=Path(C.DATA_DIR), help="Folder dataset")
    ap.add_argument("--scales", nargs="*", default=C.SCALES, help="Skala yang diuji")
    ap.add_argument("--memori", default="2g", help="Memori Spark driver (mis. 2g, 3g)")
    ap.add_argument("--no-cpu", action="store_true", help="Nonaktifkan pengukuran CPU/RAM")
    ap.add_argument("--grafik-saja", action="store_true", help="Gambar ulang grafik dari results/benchmark_ringkasan.csv")
    a = ap.parse_args()
    ringkas, detail, png = RESULT_DIR / "benchmark_ringkasan.csv", RESULT_DIR / "benchmark_detail.csv", RESULT_DIR / "grafik_benchmark.png"

    if a.grafik_saja:
        return buat_grafik(ringkas, png)
    if a.repeat < 1 or a.runs < 1 or a.warmup < 0:
        raise SystemExit("--repeat dan --runs minimal 1, --warmup minimal 0.")
    if not a.scales or any(s not in C.SCALES for s in a.scales):
        raise SystemExit(f"Skala tidak valid: {a.scales}. Pilihan: {C.SCALES}")
    if not a.dir.is_dir():
        raise SystemExit(f"Folder data tidak ada: {a.dir} (seharusnya = C:\\Project_BigData\\data\\output\\skenario)")
    print(f"Folder data: {a.dir}")
    for p in sorted(a.dir.iterdir()):
        if p.is_file():
            print(f"  - {p.name:<28} {p.stat().st_size / 1e6:10.2f} MB")
    missing = [str(C.local_file(a.dir, s, f)) for s in a.scales for f in C.FILE_FORMATS if not C.local_file(a.dir, s, f).is_file()]
    if missing:
        raise SystemExit("[!] Dataset tidak ditemukan:\n" + "\n".join(f"    - {m}" for m in missing))

    import pandas as pd
    import pyarrow.parquet as pq
    use_cpu = not a.no_cpu
    if use_cpu:
        try:
            import psutil  # noqa: F401
        except ImportError:
            print("[!] psutil belum terpasang. CPU/RAM dinonaktifkan.")
            use_cpu = False

    os.environ.setdefault("HADOOP_USER_NAME", "hadoop")  # folder induk HDFS milik user hadoop; container berjalan sebagai root
    t0 = time.perf_counter()
    spark = buat_spark(a.memori)
    print(f"Spark siap dalam {time.perf_counter() - t0:.1f} detik (tidak dihitung dalam hasil).")
    hdfs, sq = Hdfs(spark), SparkSql(spark)
    tunggu_hdfs(hdfs)

    records, storage = [], {}
    try:
        meta = C.meta_files(a.dir)  # file pendukung diunggah sekali
        if meta:
            hdfs.mkdirs(C.HDFS_META)
            meta_mb = sum(f.stat().st_size for f in meta) / 1e6
            print(f"\n=== File pendukung: {', '.join(f.name for f in meta)} ({meta_mb:.3f} MB) ===")

            def cek_meta():
                for f in meta:
                    if hdfs.size(f"{C.HDFS_META}/{f.name}") != f.stat().st_size:
                        raise RuntimeError(f"ukuran {f.name} di HDFS tidak sesuai")
            run_phase(records, "meta", "META", "write_hdfs_meta",
                      lambda: [hdfs.upload(f, f"{C.HDFS_META}/{f.name}") for f in meta], mb=meta_mb, verify=cek_meta, use_cpu=use_cpu)

        for scale in a.scales:
            rows = pq.ParquetFile(C.local_file(a.dir, scale, "parquet")).metadata.num_rows
            hdfs.delete(C.hdfs_dir(scale))  # bersihkan sisa uji lama agar ukuran storage jujur
            hdfs.mkdirs(C.hdfs_dir(scale))
            for fmt in FORMATS:
                benchmark_format(hdfs, sq, records, storage, scale, fmt, rows, a, use_cpu)
    finally:
        RESULT_DIR.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(records)
        df.to_csv(detail, index=False, encoding="utf-8-sig")
        buat_ringkasan(records, storage).to_csv(ringkas, index=False, encoding="utf-8-sig")
        if not df.empty:
            ok = int(df["success"].sum())
            print(f"\nTotal {len(df)} | Berhasil {ok} | Gagal {len(df) - ok} | Success rate {ok / len(df) * 100:.2f}%")
        print(f"Detail   : {detail}\nRingkasan: {ringkas}")
        try:
            buat_grafik(ringkas, png)
        except Exception as e:  # noqa: BLE001
            print(f"[!] Grafik gagal dibuat: {type(e).__name__}: {e}")
        spark.stop()


if __name__ == "__main__":
    main()
