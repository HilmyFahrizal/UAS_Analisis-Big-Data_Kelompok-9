-- Skema Cassandra untuk hasil Spark Structured Streaming
-- Jalankan: docker compose exec -T cassandra cqlsh < cassandra/skema.cql

CREATE KEYSPACE IF NOT EXISTS uas
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Pola kueri yang dilayani:
--   (1) ringkasan per jam suatu negara pada rentang waktu tertentu
--   (2) N jam terbaru suatu negara
-- Partition key  = kategori (negara)   -> satu negara = satu partisi
-- Clustering key = waktu_mulai (DESC)  -> jam terbaru dibaca lebih dulu
-- Kedua kueri hanya membaca satu partisi yang sudah berurutan.
CREATE TABLE IF NOT EXISTS uas.ringkasan_per_jam (
  kategori    text,
  waktu_mulai timestamp,
  jumlah      bigint,
  total       double,
  PRIMARY KEY ((kategori), waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);
