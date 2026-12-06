from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = SparkSession.builder.appName("UAS-Online-Retail").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Baca data mentah dari HDFS
df = (spark.read.option("header", True).option("inferSchema", True)
      .option("escape", '"').csv(f"{HDFS}/raw/online_retail_II.csv"))
df = df.withColumnRenamed("Customer ID", "CustomerID")
df.printSchema()
n_mentah = df.count()
print("Baris mentah:", n_mentah)

# 2. Pembersihan
semua = (df.withColumn("InvoiceDate", F.to_timestamp("InvoiceDate"))
         .withColumn("Invoice", F.col("Invoice").cast("string"))
         .withColumn("StockCode", F.col("StockCode").cast("string"))
         .withColumn("CustomerID", F.col("CustomerID").cast("long"))
         .dropna(subset=["Invoice", "StockCode", "InvoiceDate", "Quantity", "Price"])
         .dropDuplicates()
         .withColumn("Revenue", F.round(F.col("Quantity") * F.col("Price"), 2))
         .withColumn("Batal", F.col("Invoice").startswith("C")))
n_semua = semua.count()
print("Baris setelah hapus kosong dan duplikat:", n_semua)
print("Baris tanpa CustomerID:", semua.filter(F.col("CustomerID").isNull()).count())
semua.write.mode("overwrite").parquet(f"{HDFS}/clean/data_semua")

# Data penjualan valid: bukan pembatalan, jumlah dan harga positif, kode produk valid
penjualan = semua.filter((~F.col("Batal")) & (F.col("Quantity") > 0)
                         & (F.col("Price") > 0)
                         & F.col("StockCode").rlike("^[0-9]{5}"))
print("Baris penjualan valid:", penjualan.count())
penjualan.write.mode("overwrite").parquet(f"{HDFS}/clean/data_penjualan")

# Analisis 1 (DataFrame): pendapatan per negara
negara = (penjualan.groupBy("Country")
          .agg(F.round(F.sum("Revenue"), 2).alias("total_pendapatan"),
               F.countDistinct("Invoice").alias("jumlah_transaksi"))
          .orderBy(F.desc("total_pendapatan")))
negara.show(10, truncate=False)
negara.write.mode("overwrite").parquet(f"{HDFS}/output/pendapatan_per_negara")
(negara.limit(10).coalesce(1).write.mode("overwrite")
 .option("header", True).csv(f"{HDFS}/output/pendapatan_per_negara_csv"))

# Analisis 2 (Spark SQL): tren pendapatan bulanan
penjualan.createOrReplaceTempView("penjualan")
bulanan = spark.sql("""
    SELECT date_format(InvoiceDate, 'yyyy-MM') AS bulan,
           ROUND(SUM(Revenue), 2) AS total_pendapatan,
           COUNT(DISTINCT Invoice) AS jumlah_transaksi
    FROM penjualan
    GROUP BY date_format(InvoiceDate, 'yyyy-MM')
    ORDER BY bulan
""")
bulanan.show(30, truncate=False)
bulanan.write.mode("overwrite").parquet(f"{HDFS}/output/pendapatan_bulanan")
(bulanan.coalesce(1).write.mode("overwrite")
 .option("header", True).csv(f"{HDFS}/output/pendapatan_bulanan_csv"))

# Analisis 3 (DataFrame): pembatalan transaksi
n_inv = semua.select("Invoice").distinct().count()
n_batal = semua.filter("Batal").select("Invoice").distinct().count()
print("Invoice total:", n_inv, "| dibatalkan:", n_batal,
      "| persen: %.2f" % (100.0 * n_batal / n_inv))
batal = (semua.filter("Batal").filter(F.col("StockCode").rlike("^[0-9]{5}"))
         .groupBy("StockCode")
         .agg(F.first("Description").alias("Description"),
              F.sum(F.abs("Quantity")).alias("qty_dibatalkan"))
         .orderBy(F.desc("qty_dibatalkan")))
batal.show(10, truncate=False)
batal.write.mode("overwrite").parquet(f"{HDFS}/output/produk_dibatalkan")
(batal.limit(10).coalesce(1).write.mode("overwrite")
 .option("header", True).csv(f"{HDFS}/output/produk_dibatalkan_csv"))

spark.stop()