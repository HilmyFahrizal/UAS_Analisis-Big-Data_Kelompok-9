#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh
# Menjalankan seluruh pipeline UAS Analisis Big Data dari klaster sampai hasil:
#
#     bash run_pipeline.sh                    # jalur batch + jalur streaming
#     bash run_pipeline.sh --tanpa-streaming  # hanya jalur batch (wajib)
#     bash run_pipeline.sh --hanya-streaming  # hanya Kafka + Spark Streaming + Cassandra
#     bash run_pipeline.sh --event=100000     # jumlah event streaming (minimal 100000; 0 = semua)
#     bash run_pipeline.sh --bagian=20 --jeda=3  # event dikirim 20 bagian, jeda 3 detik
#
# JALUR BATCH (Docker, Hadoop, Spark)
#   - menjalankan klaster, memasukkan dataset ke HDFS
#   - job MapReduce (Hadoop Streaming): total pendapatan per negara
#   - job Spark: pembersihan data dan 3 analisis (jobs/analisis_batch.py)
#   - job Spark MLlib: segmentasi RFM + KMeans (jobs/rfm_kmeans.py)
#   - mengambil hasil dari HDFS ke folder hasil/
#
# JALUR STREAMING (Kafka, Spark Structured Streaming, Cassandra)
#   - menyiapkan event JSON Lines dari dataset (jobs/siapkan_event.py, butuh pandas di laptop)
#   - membuat topic Kafka dan tabel Cassandra (cassandra/skema.cql)
#   - menjalankan job streaming (jobs/streaming.py) yang TERUS BERJALAN, lalu mengirim
#     event ke Kafka BERTAHAP (beberapa bagian dengan jeda), mengikuti panduan UAS.
#     Job mengagregasi per menit per negara dan menyimpan hasilnya ke Cassandra
#   - setelah semua event tercatat di Cassandra, job dihentikan
#   - verifikasi otomatis: jumlah event Kafka = jumlah event di Cassandra
#
# Terakhir, grafik dibuat (visualisasi.py) jika pandas/matplotlib tersedia.
# Skrip aman dijalankan berulang kali (hasil lama ditimpa).
# Pengguna Windows: jalankan dari Git Bash atau WSL.
# File ini harus berakhiran baris LF (bukan CRLF). Lihat .gitattributes.
# =============================================================================
set -Eeuo pipefail

# Git Bash (Windows) mengubah path berawalan "/" menjadi path Windows.
# Dua baris ini mematikannya. Di Linux/macOS tidak berpengaruh.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

cd "$(dirname "${BASH_SOURCE[0]}")"

# ----------------------------------------------------------------------------
# Konfigurasi dan opsi
# ----------------------------------------------------------------------------
DATASET="data/online_retail_II.csv"
BERKAS="$(basename "$DATASET")"
EVENT_JSONL="data/event/transaksi.jsonl"
BAGIAN_DIR="data/event/bagian"
HDFS_BASE="/user/hadoop"
HDFS_RAW="${HDFS_BASE}/raw"
HDFS_OUT="${HDFS_BASE}/output"
STREAMING_JAR="/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar"
PAKET_STREAMING="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
TOPIK="transaksi"
LAYANAN_BATCH="namenode datanode resourcemanager nodemanager spark-master spark-worker"
TIMEOUT_TUNGGU=420   # detik

JALUR_BATCH=1
JALUR_STREAMING=1
JUMLAH_EVENT=200000
BAGIAN=20
JEDA=3

bantuan() {
  cat <<'TEKS'
Penggunaan: bash run_pipeline.sh [opsi]

  (tanpa opsi)         jalur batch + jalur streaming
  --tanpa-streaming    hanya jalur batch (wajib)
  --hanya-streaming    hanya jalur streaming (Kafka + Spark Streaming + Cassandra)
  --event=N            jumlah event streaming (default 200000, minimal 100000, 0 = semua)
  --bagian=N           event dikirim ke Kafka dalam N bagian (default 20)
  --jeda=S             jeda antarbagian dalam detik (default 3)
  -h, --help           tampilkan bantuan ini
TEKS
}

for arg in "$@"; do
  case "$arg" in
    --tanpa-streaming) JALUR_STREAMING=0 ;;
    --hanya-streaming) JALUR_BATCH=0 ;;
    --event=*)         JUMLAH_EVENT="${arg#--event=}" ;;
    --bagian=*)        BAGIAN="${arg#--bagian=}" ;;
    --jeda=*)          JEDA="${arg#--jeda=}" ;;
    -h|--help)         bantuan; exit 0 ;;
    *)                 echo "Opsi tidak dikenal: $arg" >&2; bantuan >&2; exit 1 ;;
  esac
done

if [ "$JALUR_BATCH" -eq 0 ] && [ "$JALUR_STREAMING" -eq 0 ]; then
  echo "Opsi --tanpa-streaming dan --hanya-streaming tidak dapat dipakai bersamaan." >&2
  exit 1
fi
if ! [[ "$JUMLAH_EVENT" =~ ^[0-9]+$ ]]; then
  echo "--event harus berupa angka (0 = semua, atau minimal 100000)." >&2
  exit 1
fi
if [ "$JUMLAH_EVENT" -ne 0 ] && [ "$JUMLAH_EVENT" -lt 100000 ]; then
  echo "--event minimal 100000 (syarat UAS), atau 0 untuk semua event." >&2
  exit 1
fi

if ! [[ "$BAGIAN" =~ ^[0-9]+$ ]] || [ "$BAGIAN" -lt 1 ]; then
  echo "--bagian harus bilangan bulat >= 1." >&2; exit 1
fi
if ! [[ "$JEDA" =~ ^[0-9]+$ ]]; then
  echo "--jeda harus bilangan bulat >= 0 (detik)." >&2; exit 1
fi

MULAI=$(date +%s)

# ----------------------------------------------------------------------------
# Fungsi bantu
# ----------------------------------------------------------------------------
info()  { printf '\n\033[1;34m== %s ==\033[0m\n' "$*"; }
ok()    { printf '\033[1;32m[OK]\033[0m %s\n' "$*"; }
gagal() { printf '\033[1;31m[GAGAL]\033[0m %s\n' "$*" >&2; trap - ERR; exit 1; }
GALAT_DICETAK=0
trap 'if [ "$GALAT_DICETAK" -eq 0 ]; then GALAT_DICETAK=1; printf "\033[1;31m[GAGAL]\033[0m Skrip berhenti di baris %s. Lihat pesan di atas dan bagian Pemecahan masalah di README.md.\n" "$LINENO" >&2; fi' ERR

# Menjalankan perintah di container (tanpa TTY agar aman di skrip)
nn()   { docker compose exec -T namenode "$@"; }
cass() { docker compose exec -T cassandra "$@"; }
kf()   { docker compose exec -T kafka "$@"; }

# tunggu "<deskripsi>" <perintah...> : ulangi perintah tiap 5 detik sampai berhasil
tunggu() {
  local deskripsi="$1" detik=0
  shift
  until "$@"; do
    detik=$((detik + 5))
    if [ "$detik" -ge "$TIMEOUT_TUNGGU" ]; then
      gagal "Timeout (${TIMEOUT_TUNGGU} detik) menunggu: ${deskripsi}"
    fi
    sleep 5
  done
  ok "$deskripsi"
}

datanode_siap() {
  local laporan
  laporan=$(nn hdfs dfsadmin -report 2>/dev/null) || return 1
  [[ "$laporan" == *"Live datanodes (1)"* ]]
}

safemode_mati() {
  local status
  status=$(nn hdfs dfsadmin -safemode get 2>/dev/null) || return 1
  [[ "$status" == *"OFF"* ]]
}

spark_worker_siap() {
  command -v curl >/dev/null 2>&1 || return 0   # tanpa curl: lewati pengecekan
  local json re='"aliveworkers"[^0-9]*[1-9]'
  json=$(curl -s --max-time 5 http://localhost:8080/json/ 2>/dev/null) || return 1
  [[ "$json" =~ $re ]]
}

kafka_siap() {
  kf /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1
}

cassandra_siap() {
  local s
  s=$(cass nodetool status 2>/dev/null) || return 1
  grep -q "^UN" <<< "$s"
}

cqlsh_siap() {
  cass cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1
}

topik_tidak_ada() {
  local daftar
  daftar=$(kf /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null) || return 1
  ! grep -qx "$TOPIK" <<< "$daftar"
}

# angka_cql "<perintah CQL>" : mengambil satu nilai angka dari keluaran cqlsh
angka_cql() {
  cass cqlsh --request-timeout=120 -e "$1" 2>/dev/null \
    | grep -E '^[[:space:]]*[0-9][0-9.eE+-]*[[:space:]]*$' \
    | tr -d '[:space:]' || true
}

# run_spark <nama_skrip_tanpa_ekstensi>
# Log lengkap : logs/<nama>.log   (tidak ikut Git)
# Log ringkas : hasil/log_<nama>.txt (tanpa baris INFO/WARN; berisi angka dan tabel)
run_spark() {
  local nama="$1" status
  set +e +o pipefail
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --executor-memory 1g \
      --conf spark.ui.showConsoleProgress=false \
      "/opt/jobs/${nama}.py" 2>&1 \
    | tee "logs/${nama}.log" \
    | grep -vE '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (INFO|WARN)' \
    | tee "hasil/log_${nama}.txt"
  status=${PIPESTATUS[0]}
  set -e -o pipefail
  [ "$status" -eq 0 ] || gagal "Job Spark '${nama}' gagal (kode ${status}). Detail: logs/${nama}.log"
  ok "Job Spark '${nama}' selesai"
}

# Job streaming berjalan terus di latar belakang selama event dikirim bertahap.
PID_STREAMING=""

# aplikasi_streaming_terdaftar : aplikasi UAS-Streaming muncul di Spark Master
aplikasi_streaming_terdaftar() {
  command -v curl >/dev/null 2>&1 || return 0   # tanpa curl: lewati pengecekan
  local json
  json=$(curl -s --max-time 5 http://localhost:8080/json/ 2>/dev/null) || return 1
  [[ "$json" == *"UAS-Streaming"* ]]
}

# mulai_streaming : spark-submit di latar belakang (terus berjalan)
mulai_streaming() {
  : > logs/streaming.log
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --total-executor-cores 1 --executor-memory 1g \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --conf spark.ui.showConsoleProgress=false \
      --packages "$PAKET_STREAMING" \
      /opt/jobs/streaming.py > logs/streaming.log 2>&1 &
  PID_STREAMING=$!
}

# job_masih_hidup : klien docker compose exec belum berhenti
job_masih_hidup() {
  [ -n "$PID_STREAMING" ] && kill -0 "$PID_STREAMING" 2>/dev/null
}

# henti_streaming : hentikan job di container, lalu bersihkan proses latar belakang
henti_streaming() {
  docker compose exec -T spark-master sh -c 'pkill -f "/opt/jobs/[s]treaming.py"' >/dev/null 2>&1 || true
  local i
  for i in 1 2 3 4 5 6; do
    job_masih_hidup || break
    sleep 2
  done
  if job_masih_hidup; then
    kill "$PID_STREAMING" 2>/dev/null || true
    echo "Peringatan: jika UAS-Streaming masih RUNNING di http://localhost:8080, hentikan dengan tombol (kill)." >&2
  fi
  wait "$PID_STREAMING" 2>/dev/null || true
  PID_STREAMING=""
}

# Pastikan job streaming latar belakang tidak tertinggal bila skrip dihentikan atau gagal
bersihkan_streaming() {
  if [ -n "${PID_STREAMING:-}" ]; then henti_streaming >/dev/null 2>&1 || true; fi
}
trap bersihkan_streaming EXIT

# ambil_csv <folder_hdfs_di_output> <nama_file_lokal>
ambil_csv() {
  nn hdfs dfs -cat "${HDFS_OUT}/$1/part-*.csv" > "hasil/$2"
  [ -s "hasil/$2" ] || gagal "File hasil kosong: hasil/$2"
  ok "hasil/$2"
}

# ----------------------------------------------------------------------------
# Persiapan: pemeriksaan awal
# ----------------------------------------------------------------------------
info "Pemeriksaan awal"
command -v docker >/dev/null 2>&1 || gagal "Docker belum terpasang."
docker info >/dev/null 2>&1 || gagal "Docker belum berjalan. Buka Docker Desktop dan tunggu sampai 'Engine running'."
docker compose version >/dev/null 2>&1 || gagal "Plugin Docker Compose v2 tidak ditemukan."
[ -f "$DATASET" ] || gagal "Dataset tidak ditemukan: ${DATASET}. Lihat bagian 'Dataset' di README.md."
HEADER=$(head -n 1 "$DATASET")
[[ "$HEADER" == *"Customer ID"* && "$HEADER" == *"InvoiceDate"* ]] \
  || gagal "Header ${DATASET} tidak sesuai. Kolom wajib: Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country."

if [ "$JALUR_BATCH" -eq 1 ]; then
  for f in jobs/mapper.py jobs/reducer.py jobs/run_py.sh jobs/analisis_batch.py jobs/rfm_kmeans.py visualisasi.py; do
    [ -f "$f" ] || gagal "File untuk jalur batch tidak ditemukan: ${f}"
  done
fi

if [ "$JALUR_STREAMING" -eq 1 ]; then
  for f in jobs/siapkan_event.py jobs/streaming.py cassandra/skema.cql; do
    [ -f "$f" ] || gagal "File untuk jalur streaming tidak ditemukan: ${f}"
  done
  PY=""
  for kandidat in python python3; do
    if command -v "$kandidat" >/dev/null 2>&1 \
       && "$kandidat" -c "import pandas" >/dev/null 2>&1; then
      PY="$kandidat"
      break
    fi
  done
  [ -n "$PY" ] || gagal "Jalur streaming butuh Python 3 dengan pandas di laptop. Jalankan: pip install -r requirements.txt (atau pakai --tanpa-streaming)."
fi

mkdir -p logs hasil gambar
ok "Docker siap, dataset ditemukan ($(du -h "$DATASET" | cut -f1))"

# ----------------------------------------------------------------------------
# Persiapan: klaster
# ----------------------------------------------------------------------------
info "Menjalankan klaster (docker compose up -d --build)"
if [ "$JALUR_STREAMING" -eq 1 ]; then
  docker compose up -d --build
else
  # shellcheck disable=SC2086
  docker compose up -d --build $LAYANAN_BATCH
fi

info "Menunggu layanan siap"
tunggu "DataNode terhubung (Live datanodes = 1)" datanode_siap
tunggu "HDFS keluar dari safe mode" safemode_mati
tunggu "Spark worker terdaftar (ALIVE)" spark_worker_siap
if [ "$JALUR_STREAMING" -eq 1 ]; then
  tunggu "Kafka siap" kafka_siap
  tunggu "Cassandra siap (status UN)" cassandra_siap
  tunggu "cqlsh dapat terhubung ke Cassandra" cqlsh_siap
fi

# ============================================================================
# JALUR BATCH
# ============================================================================
if [ "$JALUR_BATCH" -eq 1 ]; then

  info "[Batch] Memasukkan dataset ke HDFS"
  nn hdfs dfs -mkdir -p "$HDFS_RAW"
  nn hdfs dfs -put -f "/data/${BERKAS}" "${HDFS_RAW}/"
  nn hdfs dfs -ls -h "$HDFS_RAW"

  info "[Batch] MapReduce (Hadoop Streaming): total pendapatan per negara"
  # Image apache/hadoop tidak punya "python3"; run_py.sh memilih python3 atau python.
  docker compose cp jobs/mapper.py  namenode:/tmp/mapper.py
  docker compose cp jobs/reducer.py namenode:/tmp/reducer.py
  docker compose cp jobs/run_py.sh  namenode:/tmp/run_py.sh
  nn hdfs dfs -rm -r -f "${HDFS_OUT}/mr_revenue_country" >/dev/null
  nn hadoop jar "$STREAMING_JAR" \
      -files /tmp/mapper.py,/tmp/reducer.py,/tmp/run_py.sh \
      -mapper "sh run_py.sh mapper.py" \
      -reducer "sh run_py.sh reducer.py" \
      -input "${HDFS_RAW}/${BERKAS}" \
      -output "${HDFS_OUT}/mr_revenue_country" 2>&1 \
    | tee logs/mapreduce.log | tail -n 25
  nn hdfs dfs -cat "${HDFS_OUT}/mr_revenue_country/part-*" \
    | sort -t "$(printf '\t')" -k2,2 -nr > hasil/mr_pendapatan_per_negara.tsv
  ok "MapReduce selesai. 5 negara teratas:"
  head -n 5 hasil/mr_pendapatan_per_negara.tsv

  info "[Batch] Spark: pembersihan data dan 3 analisis (analisis_batch.py)"
  run_spark analisis_batch

  info "[Batch] Spark MLlib: segmentasi pelanggan RFM + KMeans (rfm_kmeans.py)"
  run_spark rfm_kmeans

  info "[Batch] Mengambil hasil dari HDFS ke folder hasil/"
  ambil_csv pendapatan_per_negara_csv pendapatan_per_negara.csv
  ambil_csv pendapatan_bulanan_csv    pendapatan_bulanan.csv
  ambil_csv produk_dibatalkan_csv     produk_dibatalkan.csv
  ambil_csv rfm_profil_csv            rfm_profil.csv

  for d in clean/data_semua clean/data_penjualan \
           output/pendapatan_per_negara output/pendapatan_bulanan \
           output/produk_dibatalkan output/rfm_pelanggan output/rfm_profil \
           output/mr_revenue_country; do
    nn hdfs dfs -test -d "${HDFS_BASE}/${d}" || gagal "Folder HDFS tidak ditemukan: ${HDFS_BASE}/${d}"
  done
  ok "Semua folder output batch ada di HDFS"
  nn hdfs dfs -du -h "${HDFS_BASE}/clean" "${HDFS_BASE}/output"

fi

# ============================================================================
# JALUR STREAMING (Kafka -> Spark Structured Streaming -> Cassandra)
# ============================================================================
if [ "$JALUR_STREAMING" -eq 1 ]; then

  info "[Streaming] Menyiapkan event JSON Lines dari dataset"
  "$PY" jobs/siapkan_event.py --maks "$JUMLAH_EVENT" | tee logs/siapkan_event.log
  [ -s "$EVENT_JSONL" ] || gagal "Berkas event tidak terbentuk: ${EVENT_JSONL}"
  JUMLAH_EVENT_AKTUAL=$(wc -l < "$EVENT_JSONL" | tr -d '[:space:]')
  NILAI_EVENT=$(grep "Total nilai" logs/siapkan_event.log | sed 's/.*: *//')
  ok "${JUMLAH_EVENT_AKTUAL} event siap, total nilai ${NILAI_EVENT} GBP"

  info "[Streaming] Menyiapkan Cassandra dan Kafka"
  docker compose exec -T cassandra cqlsh < cassandra/skema.cql
  cass cqlsh -e "TRUNCATE uas.ringkasan_per_menit;"
  ok "Tabel uas.ringkasan_per_menit siap (kosong)"
  nn hdfs dfs -rm -r -f "${HDFS_BASE}/checkpoint/streaming" >/dev/null
  kf /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$TOPIK" --if-exists >/dev/null 2>&1 || true
  tunggu "Topic lama terhapus" topik_tidak_ada
  kf /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create \
      --topic "$TOPIK" --partitions 3 --replication-factor 1 --if-not-exists
  kf /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "$TOPIK" | head -n 1

  info "[Streaming] Menjalankan job Spark Structured Streaming (terus berjalan)"
  echo "(Kafka -> jendela 1 menit per negara -> Cassandra; eksekusi pertama mengunduh paket, bisa beberapa menit)"
  mulai_streaming
  tunggu_streaming_siap() {
    if ! job_masih_hidup; then
      tail -n 40 logs/streaming.log >&2
      gagal "Job streaming berhenti sebelum siap. Detail: logs/streaming.log"
    fi
    aplikasi_streaming_terdaftar
  }
  tunggu "Aplikasi UAS-Streaming terdaftar di Spark Master" tunggu_streaming_siap
  sleep 15   # beri waktu kueri streaming mulai membaca topic

  info "[Streaming] Mengirim event ke Kafka bertahap (producer): ${BAGIAN} bagian, jeda ${JEDA} detik"
  PER_BAGIAN=$(( (JUMLAH_EVENT_AKTUAL + BAGIAN - 1) / BAGIAN ))
  rm -rf "$BAGIAN_DIR" && mkdir -p "$BAGIAN_DIR"
  awk -v per="$PER_BAGIAN" -v dir="$BAGIAN_DIR" '
    (NR - 1) % per == 0 { if (f != "") close(f); f = sprintf("%s/bagian_%03d.jsonl", dir, ++n) }
    { print > f }
  ' "$EVENT_JSONL"
  JUMLAH_BAGIAN=$(ls "$BAGIAN_DIR" | wc -l | tr -d '[:space:]')
  i=0
  for f in "$BAGIAN_DIR"/bagian_*.jsonl; do
    i=$((i + 1))
    if ! job_masih_hidup; then
      tail -n 40 logs/streaming.log >&2
      gagal "Job streaming berhenti saat event dikirim. Detail: logs/streaming.log"
    fi
    kf /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server kafka:9092 --topic "$TOPIK" < "$f"
    printf '[%d/%d] %s terkirim\n' "$i" "$JUMLAH_BAGIAN" "$(basename "$f")"
    if [ "$i" -lt "$JUMLAH_BAGIAN" ]; then sleep "$JEDA"; fi
  done
  OFFSET_TOTAL=$(kf /opt/kafka/bin/kafka-get-offsets.sh \
      --bootstrap-server kafka:9092 --topic "$TOPIK" \
    | awk -F: '{s += $3} END {print s + 0}')
  [ "$OFFSET_TOTAL" = "$JUMLAH_EVENT_AKTUAL" ] \
    || gagal "Jumlah pesan di Kafka (${OFFSET_TOTAL}) tidak sama dengan jumlah event (${JUMLAH_EVENT_AKTUAL})."
  ok "Kafka menerima ${OFFSET_TOTAL} event"

  info "[Streaming] Menunggu semua event tercatat di Cassandra"
  detik=0
  while true; do
    SUM_SAAT_INI=$(angka_cql "SELECT SUM(jumlah) FROM uas.ringkasan_per_menit;")
    echo "  event di Cassandra: ${SUM_SAAT_INI:-0} / ${JUMLAH_EVENT_AKTUAL}"
    if [ "${SUM_SAAT_INI:-0}" = "$JUMLAH_EVENT_AKTUAL" ]; then break; fi
    if ! job_masih_hidup; then
      tail -n 40 logs/streaming.log >&2
      gagal "Job streaming berhenti sebelum semua event diproses."
    fi
    detik=$((detik + 10))
    if [ "$detik" -ge "$TIMEOUT_TUNGGU" ]; then
      henti_streaming
      gagal "Timeout: event di Cassandra (${SUM_SAAT_INI:-0}) belum sama dengan ${JUMLAH_EVENT_AKTUAL}. Lihat logs/streaming.log"
    fi
    sleep 10
  done
  henti_streaming
  grep -E '^\[batch |Exception|^ERROR' logs/streaming.log > hasil/log_streaming.txt || true
  ok "Job streaming dihentikan; log batch: hasil/log_streaming.txt"

  info "[Streaming] Verifikasi hasil di Cassandra"
  SUM_EVENT=$(angka_cql "SELECT SUM(jumlah) FROM uas.ringkasan_per_menit;")
  SUM_NILAI=$(angka_cql "SELECT SUM(total) FROM uas.ringkasan_per_menit;")
  BARIS=$(angka_cql "SELECT COUNT(*) FROM uas.ringkasan_per_menit;")
  [ -n "$SUM_EVENT" ] && [ -n "$SUM_NILAI" ] || gagal "Tidak dapat membaca hasil dari Cassandra (tabel kosong?)."

  cat > hasil/verifikasi_streaming.txt <<EOF
Verifikasi jalur streaming ($(date '+%Y-%m-%d %H:%M:%S'))
Event dikirim ke Kafka           : ${JUMLAH_EVENT_AKTUAL}
Total offset di topic Kafka      : ${OFFSET_TOTAL}
Total event di Cassandra (SUM)   : ${SUM_EVENT}
Jumlah baris (jendela) Cassandra : ${BARIS}
Total nilai event (GBP)          : ${NILAI_EVENT}
Total nilai di Cassandra (SUM)   : ${SUM_NILAI}  (cqlsh menampilkan 5 digit signifikan)
EOF
  cat hasil/verifikasi_streaming.txt

  [ "$SUM_EVENT" = "$JUMLAH_EVENT_AKTUAL" ] \
    || gagal "Total event di Cassandra (${SUM_EVENT}) tidak sama dengan event yang dikirim (${JUMLAH_EVENT_AKTUAL}). Ada event yang hilang atau terbuang watermark."
  awk -v a="$SUM_NILAI" -v b="$NILAI_EVENT" \
      'BEGIN { d = a - b; if (d < 0) d = -d; exit !(d <= 0.001 * b) }' \
    || gagal "Total nilai di Cassandra (${SUM_NILAI}) menyimpang dari total nilai event (${NILAI_EVENT})."
  ok "Verifikasi lolos: tidak ada event yang hilang"

  info "[Streaming] Contoh kueri sesuai pola tabel (satu partisi)"
  cass cqlsh -e "SELECT * FROM uas.ringkasan_per_menit WHERE kategori='United Kingdom' LIMIT 10;" \
    | tee hasil/contoh_kueri_cassandra.txt

fi

# ============================================================================
# Visualisasi (berjalan di laptop, bukan di Docker)
# ============================================================================
if [ "$JALUR_BATCH" -eq 1 ]; then
  info "Membuat grafik"
  PYV=""
  for kandidat in python python3; do
    if command -v "$kandidat" >/dev/null 2>&1 \
       && "$kandidat" -c "import pandas, matplotlib" >/dev/null 2>&1; then
      PYV="$kandidat"
      break
    fi
  done
  if [ -n "$PYV" ]; then
    "$PYV" visualisasi.py
    ok "Grafik tersimpan di folder gambar/"
  else
    echo "Dilewati: pandas/matplotlib belum terpasang. Jalankan:"
    echo "    pip install -r requirements.txt && python visualisasi.py"
  fi
fi

# ----------------------------------------------------------------------------
# Selesai
# ----------------------------------------------------------------------------
SELESAI=$(date +%s)
DURASI=$((SELESAI - MULAI))
info "Pipeline selesai dalam $((DURASI / 60)) menit $((DURASI % 60)) detik"
echo "Hasil analisis : hasil/"
echo "Grafik         : gambar/"
echo "Log lengkap    : logs/"
echo "Antarmuka web  : HDFS http://localhost:9870 | YARN http://localhost:8088 | Spark http://localhost:8080"