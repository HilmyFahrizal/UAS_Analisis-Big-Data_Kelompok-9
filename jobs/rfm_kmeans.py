from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

HDFS = "hdfs://namenode:8020/user/hadoop"
K_FINAL = 4   # ubah setelah melihat nilai silhouette di bawah

spark = SparkSession.builder.appName("UAS-RFM-KMeans").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

jual = (spark.read.parquet(f"{HDFS}/clean/data_penjualan")
        .filter(F.col("CustomerID").isNotNull()))

# Tanggal acuan = transaksi terakhir di data
tgl_acuan = jual.agg(F.max("InvoiceDate")).first()[0]

rfm = (jual.groupBy("CustomerID")
       .agg(F.datediff(F.lit(tgl_acuan), F.max("InvoiceDate")).alias("recency"),
            F.countDistinct("Invoice").alias("frequency"),
            F.round(F.sum("Revenue"), 2).alias("monetary"))
       .filter(F.col("monetary") > 0))
print("Jumlah pelanggan:", rfm.count())

# Log transform (data RFM sangat miring), lalu standardisasi
fitur = (rfm.withColumn("r_log", F.log1p("recency"))
            .withColumn("f_log", F.log1p("frequency"))
            .withColumn("m_log", F.log1p("monetary")))
vec = VectorAssembler(inputCols=["r_log", "f_log", "m_log"],
                      outputCol="fitur_mentah").transform(fitur)
skala = StandardScaler(inputCol="fitur_mentah", outputCol="fitur",
                       withMean=True, withStd=True).fit(vec)
data = skala.transform(vec).cache()

# Pilih jumlah klaster: bandingkan silhouette untuk k = 2..6
evaluator = ClusteringEvaluator(featuresCol="fitur", metricName="silhouette")
for k in range(2, 7):
    m = KMeans(k=k, seed=42, featuresCol="fitur").fit(data)
    print("k =", k, "| silhouette = %.4f" % evaluator.evaluate(m.transform(data)))

# Model akhir
model = KMeans(k=K_FINAL, seed=42, featuresCol="fitur",
               predictionCol="cluster").fit(data)
hasil = model.transform(data).select("CustomerID", "recency", "frequency",
                                     "monetary", "cluster")
hasil.write.mode("overwrite").parquet(f"{HDFS}/output/rfm_pelanggan")

profil = (hasil.groupBy("cluster")
          .agg(F.count("*").alias("jumlah_pelanggan"),
               F.round(F.avg("recency"), 1).alias("rata_recency"),
               F.round(F.avg("frequency"), 1).alias("rata_frequency"),
               F.round(F.avg("monetary"), 2).alias("rata_monetary"),
               F.round(F.sum("monetary"), 2).alias("total_monetary"))
          .orderBy("cluster"))
profil.show(truncate=False)
profil.write.mode("overwrite").parquet(f"{HDFS}/output/rfm_profil")
(profil.coalesce(1).write.mode("overwrite").option("header", True)
 .csv(f"{HDFS}/output/rfm_profil_csv"))
spark.stop()