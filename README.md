# UAS Analisis Big Data: Pipeline Docker, Hadoop, Spark, Kafka, dan Cassandra

**Analisis transaksi ritel online (Online Retail II) dengan klaster Hadoop + Spark di Docker, ditambah jalur streaming Kafka + Cassandra**

UAS Analisis Big Data | Kelas 2023D | Kelompok 9

| Nama | NIM | Tugas |
|---|---|---|
| Muh. Hilmy Fahrizal | 23031554125 | Infrastruktur Docker, Hadoop (HDFS/YARN), & Spark (`Dockerfile`); otomasi pipeline (`run_pipeline.sh`); manajemen repositori & `README.md`; diagram arsitektur; penyusunan laporan; slide presentasi |
| Nando Septian Prisandy | 23031554057 | Pencarian & ingest dataset ke HDFS; pembersihan data & analisis Spark (DataFrame/SQL); visualisasi grafik; konfigurasi Kafka & persiapan event streaming; penyusunan laporan; slide presentasi |
| Fadhil Muhamad | 23031554090 | Job MapReduce (Hadoop Streaming); segmentasi pelanggan RFM (Spark MLlib); Spark Structured Streaming; skema & verifikasi Cassandra; uji reproduksi; penyusunan laporan; slide presentasi |

## Daftar isi

1. [Ringkasan](#1-ringkasan)
2. [Pertanyaan bisnis](#2-pertanyaan-bisnis)
3. [Arsitektur](#3-arsitektur)
4. [Teknologi dan versi](#4-teknologi-dan-versi)
5. [Struktur repositori](#5-struktur-repositori)
6. [Prasyarat](#6-prasyarat)
7. [Dataset](#7-dataset)
8. [Cara menjalankan](#8-cara-menjalankan)
9. [Antarmuka web](#9-antarmuka-web)
10. [Penjelasan pipeline](#10-penjelasan-pipeline)
11. [Keluaran yang dihasilkan](#11-keluaran-yang-dihasilkan)
12. [Hasil ringkas](#12-hasil-ringkas)
13. [Mengelola klaster](#13-mengelola-klaster)
14. [Pemecahan masalah](#14-pemecahan-masalah)
15. [Keputusan desain dan keterbatasan](#15-keputusan-desain-dan-keterbatasan)
16. [Catatan reprodusibilitas](#16-catatan-reprodusibilitas)
17. [Sumber dan referensi](#17-sumber-dan-referensi)

---

## 1. Ringkasan

Proyek ini membangun pipeline big data end-to-end yang seluruhnya berjalan di Docker Compose. Dataset
**Online Retail II** (1.067.371 baris, 8 kolom) dimuat ke HDFS, diolah dengan MapReduce (Hadoop Streaming)
dan Apache Spark (DataFrame, Spark SQL, MLlib), lalu hasilnya disimpan kembali di HDFS dalam format Parquet
dan dianalisis untuk menjawab pertanyaan bisnis. Pada jalur lanjutan, transaksi diputar ulang sebagai aliran
event melalui Apache Kafka, diagregasi per jendela waktu dengan Spark Structured Streaming, dan hasilnya
disimpan di Apache Cassandra.

**Jalur wajib (batch)**

- Klaster Hadoop (NameNode, DataNode, ResourceManager, NodeManager) dan Spark standalone (master dan worker).
- Pembersihan data, satu job MapReduce, tiga analisis Spark (dua dengan DataFrame API, satu dengan Spark SQL).
- **Nilai tambah:** segmentasi pelanggan RFM dengan KMeans memakai Spark MLlib.

**Jalur lanjutan (streaming)**

- Apache Kafka (mode KRaft, tanpa ZooKeeper) sebagai antrean event; minimal 100.000 event JSON Lines.
- Spark Structured Streaming dengan agregasi berbasis jendela waktu (1 menit per negara) dan watermark.
- Apache Cassandra sebagai penyimpanan hasil, dengan tabel yang dirancang sesuai pola kueri.

Seluruh pipeline dapat dijalankan ulang dengan satu skrip (`run_pipeline.sh`).

## 2. Pertanyaan bisnis

| No | Pertanyaan | Metode |
|---|---|---|
| Q1 | Negara mana yang menyumbang pendapatan terbesar? | Spark DataFrame; pembanding dengan MapReduce |
| Q2 | Bagaimana tren pendapatan bulanan dan kapan puncak musimannya? | **Spark SQL** |
| Q3 | Berapa persen transaksi yang dibatalkan, dan produk mana yang paling sering dibatalkan? | Spark DataFrame |
| Q4 | Bagaimana segmen pelanggan berdasarkan Recency, Frequency, dan Monetary (RFM)? | Spark MLlib (KMeans) |
| Q5 | Bagaimana pendapatan per menit di tiap negara pada aliran transaksi, dan dapatkah hasilnya dikueri cepat? | Kafka + Spark Structured Streaming + Cassandra |

## 3. Arsitektur

```
                          Docker Compose (satu jaringan)

 JALUR BATCH (wajib)
 +---------+   put   +------------------------------------------------------+
 | Dataset |-------->| HDFS (NameNode + DataNode)                           |
 |  (CSV)  |         |   /raw ---> MapReduce (YARN, Hadoop Streaming)       |
 +---------+         |   /raw ---> Spark batch (DataFrame, SQL, MLlib)      |
                     |   /clean, /output  (Parquet dan CSV kecil)           |
                     +----------------------|-------------------------------+
                                            | hdfs dfs -cat
                                            v
                              hasil/*.csv --> visualisasi.py --> gambar/*.png

 JALUR STREAMING (lanjutan)
 +-----------+  JSON Lines  +---------+      +---------------------+      +-----------+
 | Event     |------------->| Kafka   |----->| Spark Structured    |----->| Cassandra |
 | (replay)  |  producer    | topic   |      | Streaming: jendela  |      | ringkasan |
 +-----------+              | 3 part. |      | 1 menit per negara  |      | _per_menit|
                            +---------+      +----------|----------+      +-----------+
                                                        | checkpoint
                                                        v
                                                      HDFS
```

| Service | Image | Port (host) | Fungsi |
|---|---|---|---|
| `namenode` | `apache/hadoop:3.4.2` | 9870 | Metadata HDFS dan UI HDFS |
| `datanode` | `apache/hadoop:3.4.2` | - | Penyimpanan blok data HDFS |
| `resourcemanager` | `apache/hadoop:3.4.2` | 8088 | Penjadwal YARN dan UI YARN |
| `nodemanager` | `apache/hadoop:3.4.2` | - | Menjalankan task MapReduce |
| `spark-master` | `uas-spark:3.5.9` (build dari `spark/Dockerfile`) | 8080, 7077, 4040 | Master Spark, UI Spark, dan UI job (4040) |
| `spark-worker` | `uas-spark:3.5.9` | 8081 | Worker Spark (2 core, 2 GB) |
| `kafka` | `apache/kafka:3.9.0` | - (internal `kafka:9092`) | Antrean event (mode KRaft) |
| `cassandra` | `cassandra:5.0` | 9042 | Basis data NoSQL untuk hasil streaming |

Pembagian peran: **HDFS menyimpan data, Spark mengolahnya, YARN menjalankan job MapReduce, Kafka menyalurkan
event, dan Cassandra menyimpan ringkasan hasil streaming.** Spark berjalan dalam mode standalone dan membaca
serta menulis HDFS lewat `hdfs://namenode:8020`. Checkpoint job streaming juga disimpan di HDFS.

## 4. Teknologi dan versi

| Komponen | Versi | Catatan |
|---|---|---|
| Apache Hadoop | 3.4.2 | Image resmi `apache/hadoop` |
| Apache Spark | 3.5.9 | Image resmi `spark:3.5.9-python3` sebagai dasar |
| Python di container Spark | Python 3 (bawaan image) | Perintah `python3` |
| Python di container Hadoop | `python` atau `python3`, bergantung image | Dipanggil lewat `jobs/run_py.sh`; mapper dan reducer kompatibel Python 2 dan 3 |
| NumPy di container | `<2` | Dibutuhkan Spark MLlib; dipasang lewat `spark/Dockerfile` |
| Apache Kafka | 3.9.0 | Image resmi `apache/kafka`, mode KRaft |
| Paket Spark-Kafka | `spark-sql-kafka-0-10_2.12:3.5.9` | Harus sama persis dengan versi Spark |
| Apache Cassandra | 5.0 | Image resmi `cassandra` (heap dibatasi 1 GB) |
| Konektor Spark-Cassandra | `spark-cassandra-connector_2.12:3.5.1` | Versi untuk Spark 3.5 |
| Docker Compose | v2 | Perintah `docker compose` |
| Python di laptop | 3.9+ | Menyiapkan event streaming dan visualisasi (`requirements.txt`) |

Versi image dikunci (tidak memakai `latest`) agar hasil dapat diulang. Paket Kafka dan konektor Cassandra
diunduh otomatis lewat `--packages` saat job streaming pertama kali dijalankan (butuh internet).

## 5. Struktur repositori

```
.
├── docker-compose.yml      # 4 service Hadoop, 2 service Spark, Kafka, Cassandra
├── config                  # konfigurasi Hadoop (variabel lingkungan, format NAMA-FILE.XML_properti=nilai)
├── spark/
│   └── Dockerfile          # image Spark + NumPy (syarat MLlib)
├── cassandra/
│   └── skema.cql           # keyspace dan tabel Cassandra (desain sesuai pola kueri)
├── jobs/
│   ├── mapper.py           # MapReduce: mapper (pendapatan per negara)
│   ├── reducer.py          # MapReduce: reducer
│   ├── run_py.sh           # pembungkus: memilih python3 atau python di container Hadoop
│   ├── analisis_batch.py   # Spark: pembersihan + 3 analisis
│   ├── rfm_kmeans.py       # Spark MLlib: RFM + KMeans
│   ├── siapkan_event.py    # menyiapkan event JSON Lines untuk Kafka
│   └── streaming.py        # Spark Structured Streaming: Kafka -> Cassandra
├── data/                   # dataset mentah (TIDAK ikut Git; letakkan sendiri)
│   ├── online_retail_II.csv
│   └── event/              # event JSON Lines hasil siapkan_event.py (dibuat otomatis)
├── hasil/                  # CSV, log ringkas, dan bukti verifikasi (dibuat oleh pipeline)
├── gambar/                 # grafik hasil visualisasi (dibuat oleh pipeline)
├── logs/                   # log lengkap Spark dan MapReduce (tidak ikut Git)
├── visualisasi.py          # membuat grafik dari hasil/*.csv
├── run_pipeline.sh         # menjalankan seluruh pipeline
├── requirements.txt        # library Python untuk laptop
├── .gitattributes          # memaksa akhir baris LF untuk skrip dan config
└── .gitignore
```

## 6. Prasyarat

| Kebutuhan | Jalur batch (wajib) | Dengan jalur streaming |
|---|---|---|
| RAM laptop | 8 GB | 16 GB disarankan |
| Alokasi memori Docker | minimal 6 GB | minimal 8 GB |
| Ruang disk kosong | 20 GB | 20 GB |
| Docker | Docker Desktop (Windows/macOS) atau Docker Engine + plugin Compose (Linux) | sama |
| Git | Untuk clone repositori | sama |
| Bash | Linux/macOS: bawaan. Windows: **Git Bash** atau WSL | sama |
| Python 3.9+ dengan `pip install -r requirements.txt` | Opsional (grafik) | **Wajib** (menyiapkan event dengan pandas) |
| Internet | Pada eksekusi pertama (image dan paket) | sama, ditambah paket Kafka/Cassandra |

Kafka dan Cassandra menambah kebutuhan memori sekitar 2,5 GB. Jika laptop terbatas, jalankan hanya jalur
wajib dengan `bash run_pipeline.sh --tanpa-streaming`.

**Pengguna Windows:**

- Docker Desktop memakai backend WSL 2. Alokasi memori diatur lewat `C:\Users\<nama>\.wslconfig`. Contoh jika
  memori Docker terlalu kecil (cek dengan `docker info | findstr "Total Memory"`):
  ```ini
  [wsl2]
  memory=8GB
  ```
  Setelah mengubahnya jalankan `wsl --shutdown`, lalu buka kembali Docker Desktop.
- Di Git Bash, path berawalan `/` diubah otomatis menjadi path Windows sehingga perintah `docker compose exec`
  gagal. `run_pipeline.sh` sudah mengatasinya. Untuk perintah manual, jalankan dulu `export MSYS_NO_PATHCONV=1`
  (atau tambahkan ke `~/.bashrc` agar permanen).

## 7. Dataset

| Item | Keterangan |
|---|---|
| Nama | Online Retail II |
| Sumber asli | UCI Machine Learning Repository: https://archive.ics.uci.edu/dataset/502/online+retail+ii |
| Salinan yang dipakai | Hugging Face: https://huggingface.co/datasets/attik/Online-Retail-II-UCI |
| Lisensi | Creative Commons Attribution 4.0 International (CC BY 4.0), sesuai halaman dataset di UCI |
| Tanggal unduh | 5 Desember 2026 |
| Ukuran | 1.067.371 baris, 8 kolom, sekitar 90 MB (CSV) |
| Periode transaksi | Desember 2009 s.d. Desember 2011 (25 bulan menurut hasil analisis bulanan); penjualan valid pertama tercatat 1 Desember 2009 pukul 07:45 |
| Isi | Transaksi nyata sebuah toko ritel online (tanpa penggandaan data) |

**Cara menyiapkan:** unduh dataset dalam format CSV lalu simpan sebagai `data/online_retail_II.csv`.
Folder `data/` tidak ikut Git karena ukurannya besar. Jika sumber berformat Parquet, konversi dulu:

```python
import pandas as pd
df = pd.read_parquet("nama_file.parquet")
print(df.shape)  # harus (1067371, 8)
df.to_csv("data/online_retail_II.csv", index=False)
```

Header CSV wajib: `Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country`.

### Kamus data

| Kolom | Tipe | Keterangan |
|---|---|---|
| `Invoice` | string | Nomor faktur. Awalan **C** menandakan transaksi dibatalkan |
| `StockCode` | string | Kode produk (5 digit, kadang diikuti huruf). Kode non-produk seperti `POST` (ongkir) juga ada |
| `Description` | string | Nama produk |
| `Quantity` | integer | Jumlah unit per baris faktur (negatif pada pembatalan) |
| `InvoiceDate` | timestamp | Waktu transaksi |
| `Price` | decimal | Harga satuan dalam GBP |
| `Customer ID` | decimal | ID pelanggan (kosong pada sebagian baris) |
| `Country` | string | Negara pelanggan |

Kolom turunan yang dibuat pipeline: `Revenue = Quantity × Price`, `Batal` (benar jika `Invoice` berawalan `C`).

### Event streaming

Jalur streaming memakai transaksi penjualan valid (aturan sama dengan pembersihan batch) yang diurutkan menurut
waktu, lalu diputar ulang ke Kafka. Satu event adalah satu objek JSON per baris (JSON Lines):

```json
{"id_transaksi": "489434-1", "waktu": "2009-12-01T07:45:00", "kategori": "United Kingdom", "nilai": 81.0}
```

| Field | Tipe | Keterangan |
|---|---|---|
| `id_transaksi` | string | Nomor faktur + nomor urut (unik) |
| `waktu` | timestamp | `InvoiceDate` (setiap event memiliki timestamp) |
| `kategori` | string | Negara pelanggan (kunci agregasi) |
| `nilai` | double | `Quantity × Price` (GBP) |

Secara bawaan 200.000 event pertama dikirim (syarat UAS: minimal 100.000). Pada eksekusi kami, event mencakup
1 Desember 2009 s.d. 25 Mei 2010, 30 negara, dengan total nilai £3.884.719,22. **Catatan:** timestamp event adalah
waktu transaksi historis, bukan waktu pengiriman. Event dikirim ke Kafka bertahap (beberapa bagian dengan jeda)
ke job streaming yang sedang berjalan, seperti contoh pada panduan UAS.

## 8. Cara menjalankan

### 8.1 Cara cepat (disarankan)

```bash
git clone https://github.com/HilmyFahrizal/UAS_Analisis-Big-Data_Kelompok-9.git
cd UAS_Analisis-Big-Data_Kelompok-9

# 1. letakkan dataset di data/online_retail_II.csv  (lihat bagian 7)

# 2. pasang library Python untuk laptop (wajib untuk jalur streaming)
pip install -r requirements.txt

# 3. jalankan seluruh pipeline
bash run_pipeline.sh
```

Opsi skrip:

| Perintah | Fungsi |
|---|---|
| `bash run_pipeline.sh` | Jalur batch + jalur streaming + grafik |
| `bash run_pipeline.sh --tanpa-streaming` | Hanya jalur batch (wajib) |
| `bash run_pipeline.sh --hanya-streaming` | Hanya Kafka + Spark Streaming + Cassandra |
| `bash run_pipeline.sh --event=100000` | Mengatur jumlah event streaming (minimal 100000; 0 = semua) |
| `bash run_pipeline.sh --bagian=20 --jeda=3` | Event dikirim ke Kafka dalam 20 bagian dengan jeda 3 detik (bawaan) |

Skrip menjalankan klaster, menunggu layanan siap, memasukkan data ke HDFS, menjalankan MapReduce dan Spark,
menyimpan hasil ke `hasil/`, menjalankan jalur streaming, **memverifikasi bahwa jumlah event di Cassandra sama
dengan jumlah event yang dikirim ke Kafka**, lalu membuat grafik di `gambar/`. Estimasi waktu 15 sampai 30
menit, tergantung mesin. Eksekusi pertama lebih lama karena mengunduh image Docker, membangun image Spark, dan
mengunduh paket Kafka dan Cassandra.

### 8.2 Langkah manual (setara dengan skrip)

Gunakan ini jika tidak ada Bash. Pengguna Git Bash jalankan dulu `export MSYS_NO_PATHCONV=1`.

#### Jalur batch

**1. Jalankan klaster dan periksa**

```bash
docker compose up -d --build
docker compose ps
```

Delapan container harus berstatus `Up` (enam bila tanpa Kafka dan Cassandra). Tunggu 1 sampai 2 menit, lalu
pastikan `http://localhost:9870` menunjukkan **Live Nodes = 1** dan `http://localhost:8080` menunjukkan
**Workers = 1 (ALIVE)**.

**2. Uji YARN (opsional)**

```bash
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
```

Berhasil jika di akhir muncul `Estimated value of Pi is 3.14...`.

**3. Masukkan dataset ke HDFS**

```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put -f /data/online_retail_II.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

**4. Job MapReduce (Hadoop Streaming)**

```bash
docker compose cp jobs/mapper.py  namenode:/tmp/mapper.py
docker compose cp jobs/reducer.py namenode:/tmp/reducer.py
docker compose cp jobs/run_py.sh  namenode:/tmp/run_py.sh
docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/output/mr_revenue_country
docker compose exec namenode hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar \
  -files /tmp/mapper.py,/tmp/reducer.py,/tmp/run_py.sh \
  -mapper "sh run_py.sh mapper.py" -reducer "sh run_py.sh reducer.py" \
  -input /user/hadoop/raw/online_retail_II.csv \
  -output /user/hadoop/output/mr_revenue_country
docker compose exec namenode hdfs dfs -cat /user/hadoop/output/mr_revenue_country/part-00000
```

**5. Job Spark: pembersihan dan analisis**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/analisis_batch.py
```

**6. Job Spark MLlib: RFM + KMeans**

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/rfm_kmeans.py
```

**7. Ambil hasil ke folder `hasil/`**

```bash
mkdir -p hasil
docker compose exec -T namenode hdfs dfs -cat "/user/hadoop/output/pendapatan_per_negara_csv/part-*.csv" > hasil/pendapatan_per_negara.csv
docker compose exec -T namenode hdfs dfs -cat "/user/hadoop/output/pendapatan_bulanan_csv/part-*.csv"    > hasil/pendapatan_bulanan.csv
docker compose exec -T namenode hdfs dfs -cat "/user/hadoop/output/produk_dibatalkan_csv/part-*.csv"     > hasil/produk_dibatalkan.csv
docker compose exec -T namenode hdfs dfs -cat "/user/hadoop/output/rfm_profil_csv/part-*.csv"            > hasil/rfm_profil.csv
```

**8. Visualisasi**

```bash
pip install -r requirements.txt
python visualisasi.py
```

#### Jalur streaming (Kafka, Spark Structured Streaming, Cassandra)

**9. Pastikan Kafka dan Cassandra siap**

```bash
docker compose ps
docker compose exec cassandra nodetool status
```

Cassandra butuh sekitar 1 sampai 2 menit. Tunggu sampai `nodetool status` menampilkan **`UN`** di awal baris.

**10. Siapkan event JSON Lines**

```bash
python jobs/siapkan_event.py
head -n 3 data/event/transaksi.jsonl
```

Catat jumlah event dan total nilai (GBP) dari keluarannya untuk verifikasi.

**11. Buat topic Kafka**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic transaksi \
  --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic transaksi \
  --bootstrap-server kafka:9092
```

**12. Buat keyspace dan tabel Cassandra**

```bash
docker compose exec -T cassandra cqlsh < cassandra/skema.cql
docker compose exec cassandra cqlsh -e "DESCRIBE TABLE uas.ringkasan_per_menit;"
```

**13. Jalankan job streaming dan kirim event bertahap (dua terminal)**

Terminal 1: jalankan job streaming (terus berjalan sampai dihentikan dengan Ctrl+C):

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 1g \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  /opt/jobs/streaming.py
```

Biarkan job berjalan (aplikasi `UAS-Streaming` berstatus RUNNING di `http://localhost:8080`). Baris
`[batch N] ...` muncul seiring event masuk. Terminal 2: pecah event menjadi 20 bagian lalu kirim bertahap:

```bash
export MSYS_NO_PATHCONV=1
rm -rf data/event/bagian && mkdir -p data/event/bagian
split -l 10000 -d -a 3 --additional-suffix=.jsonl data/event/transaksi.jsonl data/event/bagian/bagian_

for f in data/event/bagian/bagian_*.jsonl; do
  echo "Mengirim $f"
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic transaksi < "$f"
  sleep 3
done
```

Di Terminal 1 muncul baris `[batch N] jendela diperbarui dan disimpan ke Cassandra: ...` selama pengiriman.
UI job dapat dibuka di `http://localhost:4040` (tab Structured Streaming). Kirim bagian secara berurutan, jangan
paralel. Setelah semua bagian terkirim dan `SUM(jumlah)` di Cassandra sama dengan jumlah event, hentikan job dengan
Ctrl+C. `run_pipeline.sh` mengotomatiskan seluruh langkah ini (job di latar belakang, pengiriman bertahap,
menunggu hasil, lalu menghentikan job).

**14. Verifikasi**

```bash
# jumlah pesan di Kafka: jumlahkan angka terakhir ketiga partisi
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic transaksi

# total event dan total nilai di Cassandra
docker compose exec cassandra cqlsh -e "SELECT SUM(jumlah) AS total_event, SUM(total) AS total_nilai FROM uas.ringkasan_per_menit;"

# contoh isi tabel dan kueri sesuai pola tabel
docker compose exec cassandra cqlsh -e "SELECT * FROM uas.ringkasan_per_menit LIMIT 20;"
docker compose exec cassandra cqlsh -e "SELECT * FROM uas.ringkasan_per_menit WHERE kategori='United Kingdom' LIMIT 10;"
docker compose exec cassandra cqlsh -e "SELECT * FROM uas.ringkasan_per_menit WHERE kategori='United Kingdom' AND waktu_mulai >= '2010-01-01' AND waktu_mulai < '2010-01-08';"
```

Berhasil jika jumlah offset Kafka = jumlah event = `total_event` di Cassandra.

**Mengulang jalur streaming dari awal**

```bash
docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming
docker compose exec cassandra cqlsh -e "TRUNCATE uas.ringkasan_per_menit;"
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic transaksi
sleep 5
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic transaksi --partitions 3 --replication-factor 1
```

Checkpoint wajib dihapus setiap topic dibuat ulang, jika tidak Spark error karena offset tidak cocok.

## 9. Antarmuka web

| Layanan | Alamat | Yang diperiksa |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | Live Nodes = 1; Utilities, Browse the file system: `/user/hadoop/raw`, `clean`, `output`, `checkpoint` |
| YARN ResourceManager | http://localhost:8088 | Job MapReduce berstatus SUCCEEDED |
| Spark Master | http://localhost:8080 | Workers = 1 (ALIVE); aplikasi `UAS-Online-Retail`, `UAS-RFM-KMeans`, dan `UAS-Streaming` di Completed Applications |
| Spark Worker | http://localhost:8081 | Detail executor |
| UI job Spark | http://localhost:4040 | Hanya saat job berjalan; tab Structured Streaming (laju input dan durasi batch) |
| Cassandra (cqlsh) | `docker compose exec cassandra cqlsh` (port 9042) | Kueri tabel `uas.ringkasan_per_menit` |

Job Spark berjalan di Spark standalone, sehingga **tidak tampil di YARN (8088)**. Yang tampil di 8088 hanya
job MapReduce.

## 10. Penjelasan pipeline

### 10.1 MapReduce (`jobs/mapper.py`, `jobs/reducer.py`)

Menghitung **total pendapatan per negara** dengan Hadoop Streaming. Mapper membaca CSV (modul `csv`),
membuang baris tidak valid (pembatalan, `Quantity` atau `Price` ≤ 0, `StockCode` non-produk), lalu
mengeluarkan pasangan `negara <tab> Quantity×Price`. Reducer menjumlahkan nilai per negara. Aturan filter
penjualan valid sama dengan Spark agar kedua hasil dapat dibandingkan, **kecuali** bahwa mapper tidak membuang baris
kosong dan duplikat (padahal Spark memakai `dropna` dan `dropDuplicates()`). Karena itu total MapReduce sedikit lebih
besar daripada Spark pada setiap negara (mis. United Kingdom 17.232.715,69 vs 16.799.849,90; selisih 2,58%),
sedangkan urutan lima negara teratas sama. Karena image Hadoop tidak menyediakan
`python3`, kedua skrip dijalankan lewat pembungkus `jobs/run_py.sh` yang memilih `python3` atau `python`; keduanya
ditulis agar kompatibel dengan Python 2 dan 3.

### 10.2 Spark: pembersihan dan analisis (`jobs/analisis_batch.py`)

**Pembersihan data**

| Langkah | Aturan | Alasan |
|---|---|---|
| Baca CSV | `header=true`, `escape='"'`, `inferSchema=true` | Kolom `Description` memuat koma dan tanda kutip |
| Ganti nama kolom | `Customer ID` menjadi `CustomerID` | Menghindari spasi di nama kolom |
| Ubah tipe | `InvoiceDate` menjadi timestamp; `CustomerID` menjadi long | Tipe data yang benar |
| Hapus nilai kosong | Kolom `Invoice`, `StockCode`, `InvoiceDate`, `Quantity`, `Price` | Baris tanpa data inti tidak bermakna |
| Hapus duplikat | `dropDuplicates()` | Baris ganda |
| Kolom turunan | `Revenue = Quantity × Price`, penanda `Batal` | Bahan analisis |
| Penjualan valid | Bukan pembatalan, `Quantity > 0`, `Price > 0`, `StockCode` diawali 5 digit | Menyaring pembatalan, retur, dan kode non-produk (ongkir, biaya) |

`CustomerID` kosong **tidak dibuang** pada data umum (tetap sah untuk analisis negara dan tren), tetapi
tidak dipakai pada segmentasi RFM.

**Analisis**

| Analisis | Metode | Keluaran di HDFS |
|---|---|---|
| Q1 Pendapatan per negara | DataFrame API (`groupBy`, `agg`) | `output/pendapatan_per_negara` (+ `_csv`) |
| Q2 Tren pendapatan bulanan | **Spark SQL** (`createOrReplaceTempView`) | `output/pendapatan_bulanan` (+ `_csv`) |
| Q3 Pembatalan transaksi | DataFrame API | `output/produk_dibatalkan` (+ `_csv`) |

Data bersih disimpan sebagai Parquet di `clean/data_semua` dan `clean/data_penjualan`.

### 10.3 Spark MLlib: RFM + KMeans (`jobs/rfm_kmeans.py`)

1. Hitung per pelanggan: **Recency** (hari sejak transaksi terakhir terhadap tanggal terakhir di data),
   **Frequency** (jumlah faktur), **Monetary** (total belanja).
2. Transformasi `log1p` (distribusi sangat miring), lalu standardisasi (`StandardScaler`).
3. Pilih jumlah klaster dengan membandingkan skor **silhouette** untuk k = 2 sampai 6.
4. Latih KMeans dengan `k = 4` dan `seed = 42`, lalu hitung profil tiap klaster.

Keluaran: `output/rfm_pelanggan` (per pelanggan) dan `output/rfm_profil` (+ `_csv`).

### 10.4 Streaming: Kafka, Spark Structured Streaming, Cassandra

**Alur:** `siapkan_event.py` membuat event JSON Lines, producer mengirimnya ke topic Kafka `transaksi`,
`streaming.py` membaca topic itu, menghitung ringkasan per jendela waktu, dan menulisnya ke Cassandra.

| Tahap | Rancangan | Alasan |
|---|---|---|
| Sumber event | Penjualan valid, diurutkan menurut `InvoiceDate`, 200.000 event pertama | Aturan sama dengan pembersihan batch; urutan waktu menjaga watermark tidak membuang event |
| Kafka | Topic `transaksi`, 3 partisi, replication factor 1, mode KRaft | Mengikuti panduan; satu broker cukup untuk skala laptop |
| Baca aliran | `startingOffsets=earliest`, pesan JSON diurai dengan skema eksplisit | Seluruh event diproses dari awal |
| Agregasi | Jendela **1 menit** per negara: jumlah event dan total nilai | Mengikuti contoh panduan UAS |
| Watermark | 60 hari pada kolom `waktu` | Event adalah data historis dari 3 partisi sehingga urutan antarpartisi tidak terjamin; watermark longgar mencegah event dibuang. Panduan memakai 2 menit untuk aliran nyata |
| Mode keluaran | `update` dengan `foreachBatch` | Hanya jendela yang berubah ditulis; Cassandra menimpa (upsert) baris berkunci sama |
| Checkpoint | `hdfs://namenode:8020/user/hadoop/checkpoint/streaming` | Pemulihan status dan offset |
| Mode job | Terus berjalan (`awaitTermination`), trigger 5 detik; event dikirim bertahap | Mengikuti panduan; `run_pipeline.sh` menghentikan job setelah semua event tercatat di Cassandra |

**Desain tabel Cassandra** (`cassandra/skema.cql`):

```sql
CREATE TABLE IF NOT EXISTS uas.ringkasan_per_menit (
  kategori    text,        -- negara
  waktu_mulai timestamp,   -- awal jendela 1 menit
  jumlah      bigint,      -- jumlah event dalam jendela
  total       double,      -- total nilai (GBP) dalam jendela
  PRIMARY KEY ((kategori), waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);
```

Tabel dirancang dari pola kueri, bukan dari bentuk data:

| Pola kueri | Contoh | Mengapa efisien |
|---|---|---|
| Ringkasan per menit suatu negara pada rentang waktu | `WHERE kategori='Germany' AND waktu_mulai >= '2010-01-01' AND waktu_mulai < '2010-02-01'` | Kunci partisi (`kategori`) ditentukan; rentang waktu dibaca berurutan |
| N menit terbaru suatu negara | `WHERE kategori='Germany' LIMIT 60` | Clustering `DESC` menaruh menit terbaru di depan |

Kueri tanpa `kategori` (misalnya hanya rentang waktu) tidak efisien di Cassandra dan sengaja tidak didukung
tabel ini.

**Verifikasi otomatis** (`run_pipeline.sh`): (1) jumlah pesan di Kafka sama dengan jumlah event yang dikirim,
(2) `SUM(jumlah)` di Cassandra sama dengan jumlah event, (3) `SUM(total)` di Cassandra sama dengan total nilai
event dalam toleransi 0,1% (cqlsh menampilkan 5 digit signifikan). Hasilnya dicatat di
`hasil/verifikasi_streaming.txt`.

## 11. Keluaran yang dihasilkan

**Di HDFS (`/user/hadoop`)**

| Path | Isi | Format |
|---|---|---|
| `raw/online_retail_II.csv` | Dataset mentah | CSV |
| `clean/data_semua` | Data setelah hapus kosong dan duplikat | Parquet |
| `clean/data_penjualan` | Penjualan valid | Parquet |
| `output/pendapatan_per_negara` | Q1 | Parquet |
| `output/pendapatan_bulanan` | Q2 | Parquet |
| `output/produk_dibatalkan` | Q3 | Parquet |
| `output/rfm_pelanggan`, `output/rfm_profil` | Q4 | Parquet |
| `output/*_csv` | Ringkasan kecil untuk visualisasi | CSV |
| `output/mr_revenue_country` | Hasil MapReduce | Teks (tab) |
| `checkpoint/streaming` | Checkpoint job streaming | Biner Spark |

**Di Kafka dan Cassandra**

| Lokasi | Isi |
|---|---|
| Topic Kafka `transaksi` | Event transaksi (JSON), 3 partisi |
| Tabel Cassandra `uas.ringkasan_per_menit` | Ringkasan per menit per negara (Q5) |

**Di laptop**

| Path | Isi |
|---|---|
| `hasil/pendapatan_per_negara.csv`, `pendapatan_bulanan.csv`, `produk_dibatalkan.csv`, `rfm_profil.csv` | Hasil analisis batch |
| `hasil/mr_pendapatan_per_negara.tsv` | Hasil MapReduce (terurut) |
| `hasil/log_analisis_batch.txt`, `hasil/log_rfm_kmeans.txt` | Keluaran program Spark tanpa baris INFO/WARN: jumlah baris tiap tahap pembersihan, tabel analisis, skor silhouette, profil klaster |
| `hasil/log_streaming.txt` | Baris `[batch N]` dari job streaming |
| `hasil/verifikasi_streaming.txt` | Perbandingan jumlah event Kafka dan Cassandra |
| `hasil/contoh_kueri_cassandra.txt` | Contoh kueri sesuai pola tabel |
| `gambar/q1_negara.png`, `q2_bulanan.png`, `q3_batal.png`, `q4_rfm.png` | Grafik |
| `data/event/transaksi.jsonl` | Event streaming (tidak ikut Git) |
| `logs/` | Log lengkap (tidak ikut Git) |

## 12. Hasil ringkas

> Angka di bawah berasal dari satu eksekusi. Nomor klaster RFM dapat berbeda pada eksekusi lain, sehingga
> segmen diberi nama berdasarkan profilnya. Rincian dan interpretasi lengkap ada di laporan.

**Q1: Pendapatan per negara**

![Pendapatan per negara](gambar/q1_negara.png)

**Temuan.** United Kingdom mendominasi dengan pendapatan sekitar £16,8 juta, lebih dari 25 kali negara kedua
(EIRE, sekitar £0,6 juta). Sembilan dari sepuluh negara teratas berada di Eropa (termasuk United Kingdom); satu-satunya
di luar Eropa adalah Australia di urutan keenam. Setelah EIRE berturut-turut Belanda, Jerman, dan Prancis.

**Interpretasi.** Bisnis sangat bergantung pada pasar domestik, sedangkan ekspor kecil dan tersebar di banyak negara.
Konsentrasi ini berarti risiko: perubahan kondisi di Inggris langsung memengaruhi total pendapatan. Peluang
pertumbuhan terdekat ada pada negara tetangga yang sudah menjadi pasar ekspor terbesar (EIRE, Belanda, Jerman,
Prancis). Karena selisihnya sangat besar, negara selain United Kingdom nyaris tidak terbaca pada grafik; untuk
analisis pasar ekspor sebaiknya dibuat grafik terpisah tanpa United Kingdom. Angka pada grafik dibulatkan; nilai
pastinya ada di `hasil/pendapatan_per_negara.csv` dan pembandingnya dari MapReduce di
`hasil/mr_pendapatan_per_negara.tsv`.

**Q2: Tren pendapatan bulanan**

![Tren bulanan](gambar/q2_bulanan.png)

**Temuan.** Pola musiman terlihat jelas dan berulang pada dua tahun. Pada sebagian besar bulan pendapatan berkisar
£0,5 sampai £0,8 juta, mulai naik sejak September (sekitar £0,87 juta pada 2010 dan £1,03 juta pada 2011), dan
mencapai puncak pada November: sekitar £1,43 juta (2010-11) dan £1,45 juta (2011-11), yaitu hampir dua kali lipat
level dasar. Setelah itu pendapatan turun tajam pada Desember. Titik terendah ada pada Februari dan April 2011
(sekitar £0,5 juta). Level dasar 2011 mirip 2010, sehingga pertumbuhan tahunan tampak kecil; kenaikan yang
terlihat jelas hanya pada September 2011 dibanding September 2010.

**Interpretasi.** Menurut deskripsi dataset (UCI), toko menjual barang hadiah dan banyak pelanggannya adalah
pembeli grosir. Pola ini konsisten dengan pesanan stok menjelang Natal yang terkumpul pada September sampai
November, lalu menurun pada Desember ketika stok sudah dipesan dan operasional melambat menjelang libur. Data tidak
memuat penyebabnya, sehingga penjelasan ini adalah tafsiran. Desember 2010 (bulan penuh, sekitar £0,77 juta) sudah
lebih rendah dari November, sedangkan **Desember 2011 (sekitar £0,61 juta) tidak penuh** karena
data berakhir pada 9 Desember 2011 (menurut halaman dataset di UCI), sehingga penurunannya tidak boleh dibaca sebagai tren bisnis. Implikasi
operasional: stok, tenaga kerja, dan kapasitas pengiriman perlu disiapkan sebelum September.

**Q3: Pembatalan transaksi**

![Produk dibatalkan](gambar/q3_batal.png)

**Temuan.** Pembatalan menurut jumlah unit didominasi dua produk: *PAPER CRAFT , LITTLE BIRDIE* (sekitar 81.000
unit) dan *MEDIUM CERAMIC TOP STORAGE JAR* (sekitar 74.500 unit). Keduanya sekitar 8 kali lipat produk ketiga
(*ROTATING SILVER ANGELS T-LIGHT HLDR*, sekitar 9.400 unit). Produk lain berada pada kisaran 4.000 sampai 7.000
unit dan berupa perlengkapan pesta (cangkir dan piring kertas), dekorasi lilin, alat tulis, serta mug. Persentase
invoice yang dibatalkan: **15,46%** (8.292 dari 53.628 invoice).

**Interpretasi.** Dua produk teratas berada jauh di luar pola produk lain. Kemungkinan besar keduanya berasal dari
satu atau sedikit transaksi bervolume sangat besar yang kemudian dibatalkan (misalnya salah input jumlah), bukan dari
masalah produk yang berulang. Jumlah unit rentan terhadap pencilan seperti ini, sehingga analisis tambahan yang
disarankan adalah menghitung **jumlah faktur pembatalan per produk**. Untuk produk lainnya pembatalan terkait
pesanan grosir bervolume ribuan unit; pengendalian yang masuk akal adalah konfirmasi ulang pada pesanan bervolume
sangat besar sebelum diproses.

**Q4: Segmentasi pelanggan (RFM + KMeans, k = 4, 5.852 pelanggan)**

![Segmentasi RFM](gambar/q4_rfm.png)

| Segmen | Pelanggan | Rata-rata recency (hari) | Rata-rata frequency | Rata-rata belanja (GBP) | Peran |
|---|---|---|---|---|---|
| Pelanggan terbaik | 1.108 | 24,9 | 19,9 | 11.031 | Sekitar 72% total belanja dari sekitar 19% pelanggan |
| Bernilai tapi mulai pergi | 1.474 | 210,1 | 5,4 | 2.128 | Target program win-back |
| Aktif, nilai sedang | 1.224 | 27,4 | 3,0 | 833 | Potensi ditingkatkan |
| Tidak aktif, nilai rendah | 2.046 | 390,0 | 1,4 | 337 | Kontribusi kecil (sekitar 4%) |

Skor silhouette: k=2 0,6269; k=3 0,5044; **k=4 0,5300**; k=5 0,5104; k=6 0,4903. Dipilih k=4 karena
k=2 hanya memisahkan aktif dan tidak aktif, sedangkan k=4 menghasilkan segmen yang dapat ditindaklanjuti.

**Interpretasi.** Pendapatan sangat terkonsentrasi: **pelanggan terbaik (18,9% pelanggan) menyumbang sekitar 71,6%
total belanja**, sedangkan pelanggan tidak aktif (35,0% pelanggan) hanya sekitar 4,0%. Segmen "bernilai tapi mulai
pergi" (25,2% pelanggan, sekitar 18,4% belanja, tidak bertransaksi rata-rata 210 hari) adalah prioritas program
win-back karena nilai historisnya besar. Segmen aktif bernilai sedang (20,9% pelanggan, sekitar 6,0% belanja)
dapat didorong naik lewat penawaran paket atau diskon volume. Segmen tidak aktif cukup ditangani dengan kampanye
berbiaya rendah. Persentase dihitung dari total belanja pelanggan ber-ID sekitar £17,07 juta; transaksi tanpa
`Customer ID` tidak ikut. Karena segmen terbaik kecil dan sangat berharga, kehilangan sebagian anggotanya
berdampak besar sehingga layak diberi program retensi khusus.

**Q5: Streaming Kafka, Spark, dan Cassandra**

| Ukuran | Nilai |
|---|---|
| Event dikirim ke Kafka (jumlah offset 3 partisi) | 200.000 |
| Total event tersimpan di Cassandra (`SUM(jumlah)`) | 200.000 (sama, tidak ada event hilang) |
| Jumlah baris (jendela menit-negara) di Cassandra | 7.700 |
| Cakupan event | 1 Desember 2009 s.d. 25 Mei 2010, 30 negara |
| Total nilai event (GBP) | 3.884.719,22 (Cassandra: 3,8847 juta, 5 digit signifikan) |

Contoh hasil kueri satu partisi ada di `hasil/contoh_kueri_cassandra.txt`.

**Temuan.** Seluruh 200.000 event mengalir dari Kafka melalui Spark Structured Streaming ke Cassandra dan
terkonsolidasi menjadi 7.700 ringkasan menit-negara tanpa ada yang hilang. Pada 10 baris contoh kueri
United Kingdom (`hasil/contoh_kueri_cassandra.txt`, 25 Mei 2010 pukul 08:44–10:25 UTC), menit dengan jumlah
event terbanyak terjadi pada pukul 09:03 (76 event, total £562,28), sedangkan nilai transaksi tertinggi
terjadi pada pukul 09:51 (£642,93 dari 38 event). Waktu pada Cassandra tampil dalam UTC karena timestamp data
tidak membawa zona waktu.

**Interpretasi.** Tabel yang dipartisi per negara membuat kueri "riwayat per menit suatu negara" hanya membaca satu
partisi yang sudah terurut, sehingga cocok untuk dasbor per negara. Sebaliknya kueri lintas negara (misalnya negara
tersibuk pada menit tertentu) tidak efisien pada tabel ini; kebutuhan itu perlu tabel tambahan dengan kunci partisi
berbeda atau dijawab oleh analisis batch. Karena event adalah replay data historis, hasil ini membuktikan
kemampuan pipeline, bukan perilaku pelanggan saat ini.

## 13. Mengelola klaster

| Tujuan | Perintah | Data di HDFS, Kafka, Cassandra |
|---|---|---|
| Berhenti sementara | `docker compose stop` | Aman |
| Lanjutkan | `docker compose start` (tunggu 1 sampai 2 menit; Cassandra sampai `UN`) | Aman |
| Hapus klaster | `docker compose down` | **Hilang** |

HDFS, Kafka, dan Cassandra pada konfigurasi ini **tidak memakai volume**, sehingga isinya ikut hilang jika
container dihapus atau dibuat ulang. Dataset asli tetap ada di `data/`, dan `bash run_pipeline.sh` membangun
ulang semuanya.

Pemeriksaan cepat setiap membuka sesi kerja baru:

```bash
docker compose ps
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
docker compose exec cassandra nodetool status
```

Jika berkas atau tabel tidak ada, jalankan ulang `bash run_pipeline.sh`.

## 14. Pemecahan masalah

| Gejala | Penyebab umum | Solusi |
|---|---|---|
| `Live Nodes = 0` atau `0 datanode(s) running` | DataNode belum terhubung atau ID klaster tidak cocok setelah container dibuat ulang | Tunggu 1 sampai 2 menit; jika tetap, `docker compose down` lalu `docker compose up -d`. Cek `docker compose logs datanode --tail 30` |
| `Name node is in safe mode` | NameNode baru menyala | Tunggu satu menit lalu ulangi |
| `ls: '/user/hadoop/raw': No such file or directory` | HDFS baru/kosong setelah container dibuat ulang | Jalankan ulang `bash run_pipeline.sh` |
| `Could not find or load main class ...MRAppMaster` saat MapReduce | `HADOOP_MAPRED_HOME` kosong | Pastikan di `config` bernilai `/opt/hadoop` (bukan `$HADOOP_HOME`, yang dibaca dari host oleh Compose) |
| `Cannot run program "python3": error=2` saat MapReduce | Image `apache/hadoop` tidak memiliki `python3` | Jalankan mapper dan reducer lewat `jobs/run_py.sh` (memilih `python3` atau `python`); jangan memanggil `python3` langsung di perintah mapper/reducer |
| Path berubah menjadi `C:/Program Files/Git/...` | Git Bash mengubah path berawalan `/` | `export MSYS_NO_PATHCONV=1` (sudah ada di skrip) |
| `$'\r': command not found` atau konfigurasi Hadoop aneh | Akhir baris CRLF pada `run_pipeline.sh` atau `config` | Ubah ke LF (VS Code: klik CRLF di pojok kanan bawah, pilih LF). `.gitattributes` mencegahnya pada clone baru |
| `ModuleNotFoundError: No module named 'numpy'` (di container) | Image Spark standar tidak memuat NumPy | Gunakan image kustom: `docker compose up -d --build` |
| `ModuleNotFoundError: No module named 'pandas'` (di laptop) | Library laptop belum dipasang | `pip install -r requirements.txt` |
| `Permission denied` saat Spark menulis ke HDFS | Spark menulis sebagai pengguna lain | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `Connection refused` ke `namenode:8020` | NameNode belum siap | Tunggu beberapa detik setelah `docker compose up` |
| `port is already allocated` | Aplikasi lain atau klaster lama memakai port itu | `docker compose down` di folder klaster lama, atau ubah port sisi kiri di `docker-compose.yml` (mis. `"19870:9870"`) |
| Container berhenti sendiri atau laptop sangat lambat | RAM Docker tidak cukup | Naikkan memori Docker (6 GB untuk batch, 8 GB dengan streaming); tutup aplikasi lain; atau pakai `--tanpa-streaming` |
| Job Spark berstatus WAITING terus | Job lain masih memakai semua core worker | Tunggu job lain selesai atau jalankan satu per satu; hentikan job streaming yang masih RUNNING (tombol kill di `localhost:8080`) |
| `Output directory ... already exists` pada MapReduce | Folder output dari eksekusi sebelumnya | `hdfs dfs -rm -r /user/hadoop/output/mr_revenue_country` (skrip melakukannya otomatis) |
| `Docker belum berjalan` | Docker Desktop belum menyala | Buka Docker Desktop, tunggu sampai `Engine running` |
| `cqlsh` menolak koneksi (`Connection refused`) | Cassandra belum selesai start | Tunggu sampai `nodetool status` menampilkan `UN` (sekitar 1 sampai 2 menit) |
| `--packages` gagal mengunduh (`unresolved dependency`) | Internet tidak stabil atau lambat | Ulangi; pastikan ada `--conf spark.jars.ivy=/tmp/.ivy2` dan komputer terhubung ke internet |
| `Failed to find data source: kafka` atau `NoSuchMethodError` | Versi paket tidak cocok dengan versi Spark | Cek `docker compose exec spark-master /opt/spark/bin/spark-submit --version`, samakan angka di `spark-sql-kafka-0-10_2.12:<versi>` |
| Spark tidak bisa terhubung ke `kafka:9092` | Listener Kafka salah | Periksa `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092` dan `docker compose logs kafka --tail 30` |
| Error offset atau checkpoint setelah topic dibuat ulang | Checkpoint lama tidak cocok dengan topic baru | Hapus checkpoint (lihat "Mengulang jalur streaming dari awal"; skrip melakukannya otomatis) |
| `SUM(jumlah)` di Cassandra lebih kecil dari jumlah event | Event dibuang watermark karena tidak berurutan | Kirim bagian event secara berurutan dan jangan paralel; jangan mengirim ulang bagian lama; pastikan `WATERMARK` di `streaming.py` tidak diperkecil |
| Skrip gagal dengan pesan `Job streaming berhenti` | Paket Kafka/Cassandra gagal diunduh, atau resource worker dipakai job lain | Baca `logs/streaming.log`; pastikan internet aktif dan tidak ada job `UAS-Streaming` lain di `http://localhost:8080` |

## 15. Keputusan desain dan keterbatasan

- **`dfs.replication=1`** dan satu DataNode: cukup untuk simulasi di laptop, tetapi tidak ada toleransi
  kegagalan. Pada produksi minimal 3 replika. Hal yang sama berlaku untuk Kafka (satu broker,
  replication factor 1) dan Cassandra (satu node, `SimpleStrategy` dengan replication factor 1).
- **Spark standalone**, bukan di atas YARN: lebih sederhana untuk skala satu laptop. YARN dipakai untuk
  MapReduce. Menjalankan Spark di atas YARN menjadi pengembangan lanjutan.
- **HDFS, Kafka, dan Cassandra tanpa volume persisten**: dipilih agar konfigurasi tetap mengikuti panduan;
  diimbangi dengan skrip yang membangun ulang data secara otomatis.
- Pembersihan sengaja **membuang transaksi pembatalan dari analisis pendapatan**, tetapi menyimpannya untuk
  analisis pembatalan (Q3).
- Ukuran dataset (sekitar 1,07 juta baris, 90 MB) hanya sedikit di atas batas minimal; keuntungan
  pemrosesan terdistribusi lebih terlihat pada data yang jauh lebih besar.
- Bulan terakhir pada data tidak penuh (data berakhir 9 Desember 2011), sehingga penurunan di akhir periode tidak
  boleh ditafsirkan sebagai tren bisnis.
- `CustomerID` kosong pada sebagian transaksi; baris tersebut tidak ikut segmentasi RFM.
- Rata-rata per klaster RFM dipengaruhi distribusi yang miring (pelanggan grosir sangat besar).
- **Streaming berupa replay data historis.** Timestamp event adalah waktu transaksi asli (2009 dan seterusnya),
  bukan waktu saat dikirim. Jendela dan watermark dihitung terhadap waktu event, bukan waktu pemrosesan.
- Hanya 200.000 event pertama (menurut waktu) yang dikirim secara bawaan, sehingga hasil streaming mencakup
  sebagian awal periode data, bukan seluruhnya.
- Job streaming terus berjalan dan event dikirim bertahap (20 bagian, jeda 3 detik; dapat diubah dengan
  `--bagian` dan `--jeda`), sesuai panduan. `run_pipeline.sh` menghentikan job setelah `SUM(jumlah)` di Cassandra
  sama dengan jumlah event.
- Kafka memakai 3 partisi; urutan antarpartisi tidak dijamin. Karena itu event dikirim berurutan menurut
  waktu dan watermark dibuat longgar (60 hari). Panduan memakai 2 menit untuk aliran nyata; pada replay data
  historis nilai sekecil itu berisiko membuang event.
- Perbedaan kecil dari panduan: klustering `DESC` pada tabel Cassandra, trigger 5 detik, image Kafka dikunci ke
  3.9.0 (panduan: `latest`), dan `spark.sql.shuffle.partitions=4`.

## 16. Catatan reprodusibilitas

- Versi image Hadoop, Spark, Kafka, dan Cassandra dikunci; NumPy dibatasi `<2`; paket Spark-Kafka dan konektor
  Cassandra memakai versi tetap.
- KMeans memakai `seed = 42`. Nomor klaster dapat berubah antar-eksekusi, sedangkan profil segmen tetap serupa.
- `.gitattributes` memaksa akhir baris LF untuk `*.sh`, `config`, `*.py`, dan `Dockerfile` agar clone di Windows
  tidak merusak skrip dan konfigurasi.
- Event streaming diurutkan secara stabil menurut waktu, sehingga hasil agregasi per jendela sama pada setiap
  eksekusi.
- Alur uji ulang: clone ke folder baru, letakkan dataset di `data/`, `pip install -r requirements.txt`, lalu
  `bash run_pipeline.sh`. Skrip memverifikasi sendiri bahwa jumlah event di Cassandra sama dengan di Kafka.

## 17. Sumber dan referensi

- Instruksi Proyek UAS Analisis Big Data: Docker, Hadoop, dan Spark (Kelas C, D, E), Program Studi S1 Sains Data
  UNESA. Konfigurasi dasar `docker-compose.yml`, berkas `config`, serta kerangka skrip Spark dan streaming
  mengikuti panduan ini.
- Apache Hadoop 3.4.2, image `apache/hadoop`: https://hub.docker.com/r/apache/hadoop
- Apache Spark 3.5.x, dokumentasi PySpark, MLlib, dan Structured Streaming: https://spark.apache.org/docs/3.5.4/
- Apache Kafka, image `apache/kafka`: https://hub.docker.com/r/apache/kafka
- Apache Cassandra: https://cassandra.apache.org/doc/latest/
- Spark Cassandra Connector (DataStax): https://github.com/datastax/spark-cassandra-connector
- Dataset Online Retail II, UCI Machine Learning Repository: https://archive.ics.uci.edu/dataset/502/online+retail+ii