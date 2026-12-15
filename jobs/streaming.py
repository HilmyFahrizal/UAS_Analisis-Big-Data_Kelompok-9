"""
Spark Structured Streaming: Kafka -> agregasi jendela waktu 1 menit per negara -> Cassandra.

Job ini terus berjalan (awaitTermination) dan memproses event begitu masuk ke Kafka.
Hentikan dengan Ctrl+C (atau lihat run_pipeline.sh, yang menghentikannya setelah
semua event tercatat di Cassandra).

Jalankan:
    docker compose exec spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --total-executor-cores 1 --executor-memory 1g \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
      /opt/jobs/streaming.py

Versi paket Kafka harus sama persis dengan versi Spark (3.5.9);
konektor Cassandra 3.5.1 adalah versi untuk Spark 3.5.

Catatan watermark: event berasal dari data historis dan diterima dari 3 partisi Kafka,
sehingga urutan antarpartisi tidak terjamin. Watermark dibuat longgar (WATERMARK) agar
tidak ada event yang dibuang sebagai "terlambat". Mode keluaran 'update' tetap menulis
setiap jendela yang berubah tanpa menunggu watermark.
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType

TOPIK = "transaksi"
KEYSPACE = "uas"
TABEL = "ringkasan_per_menit"
CHECKPOINT = "hdfs://namenode:8020/user/hadoop/checkpoint/streaming"
WATERMARK = "60 days"

# Skema event JSON (satu objek per pesan Kafka)
skema = (StructType()
         .add("id_transaksi", StringType())
         .add("waktu", TimestampType())
         .add("kategori", StringType())
         .add("nilai", DoubleType()))

spark = (SparkSession.builder.appName("UAS-Streaming")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.shuffle.partitions", "4")   # data kecil; bawaan 200 terlalu lambat
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 1. Membaca aliran dari Kafka
mentah = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", TOPIK)
          .option("startingOffsets", "earliest")
          .load())

# 2. Mengurai JSON
event = (mentah
         .select(F.from_json(F.col("value").cast("string"), skema).alias("e"))
         .select("e.*")
         .filter(F.col("waktu").isNotNull() & F.col("kategori").isNotNull()))

# 3. Agregasi berbasis jendela waktu: jumlah event dan total nilai per menit per negara
per_menit = (event
             .withWatermark("waktu", WATERMARK)
             .groupBy(F.window("waktu", "1 minute"), "kategori")
             .agg(F.count("*").alias("jumlah"),
                  F.sum("nilai").alias("total"))
             .select(F.col("window.start").alias("waktu_mulai"),
                     "kategori", "jumlah", "total"))


# 4. Menyimpan ke Cassandra. Baris dengan kunci sama ditimpa (upsert),
#    sehingga ringkasan yang terus diperbarui tidak menimbulkan duplikat.
def simpan_ke_cassandra(batch_df, batch_id):
    batch_df.persist()
    n = batch_df.count()
    if n > 0:
        (batch_df.write.format("org.apache.spark.sql.cassandra")
         .mode("append")
         .options(keyspace=KEYSPACE, table=TABEL)
         .save())
    print(f"[batch {batch_id}] jendela diperbarui dan disimpan ke Cassandra: {n}",
          flush=True)
    batch_df.unpersist()


kueri = (per_menit.writeStream
         .outputMode("update")
         .foreachBatch(simpan_ke_cassandra)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="5 seconds")
         .start())
kueri.awaitTermination()