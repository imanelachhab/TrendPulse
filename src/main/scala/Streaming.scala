import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._

object Streaming {
  def main(args: Array[String]): Unit = {

    System.setProperty("hadoop.home.dir", "C:\\hadoop")

    val spark = SparkSession.builder()
      .appName("TrendPulse-Streaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    new java.io.File("data/input").mkdirs()
    new java.io.File("data/checkpoint").mkdirs()

    val schema = StructType(Seq(
      StructField("id",           StringType),
      StructField("title",        StringType),
      StructField("source",       StringType),
      StructField("source_type",  StringType),
      StructField("category",     StringType),
      StructField("country",      StringType),
      StructField("published_at", StringType),
      StructField("views",        StringType)
    ))

    val streamDF = spark.readStream
      .option("header", "true")
      .option("maxFilesPerTrigger", 1)
      .schema(schema)
      .csv("data/input/")

    val stopwords = Array(
      "the", "and", "for", "with", "that", "this", "from", "have",
      "will", "are", "was", "were", "has", "had", "its", "their",
      "les", "des", "une", "pour", "dans", "sur", "qui", "que",
      "par", "pas", "plus", "est", "son", "ses", "aux", "avec"
    )

    val enrichedDF = streamDF
      .filter(length(col("title")) > 15)
      .filter(!lower(col("title")).rlike("^http|www\\."))
      .filter(size(split(col("title"), " ")) >= 3)
      .dropDuplicates("title")
      .withColumn("published_ts",
        to_timestamp(col("published_at"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("hour",         hour(col("published_ts")))
      .withColumn("day_of_week",  dayofweek(col("published_ts")))
      .withColumn("title_length", length(col("title")))
      .withColumn("is_breaking",
        (unix_timestamp() - unix_timestamp(col("published_ts"))) < 7200)

    val trendsDF = enrichedDF
      .withColumn("words", split(lower(col("title")), " "))
      .withColumn("word", explode(col("words")))
      .withColumn("word", regexp_replace(col("word"), "[^a-zA-ZÀ-ÿ]", ""))
      .filter(length(col("word")) > 3)
      .filter(!col("word").isin(stopwords: _*))
      .groupBy("word", "category")
      .agg(
        count("*").alias("frequency"),
        countDistinct("source").alias("source_count")
      )
      .withColumn("trend_score", col("frequency") * col("source_count"))

    val jdbcUrl = "jdbc:postgresql://localhost:5432/trendpulse"

    val articlesQuery = enrichedDF
      .select("title", "source", "source_type", "category",
              "country", "published_at", "views",
              "hour", "day_of_week", "is_breaking")
      .writeStream
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .foreachBatch { (batchDF: org.apache.spark.sql.DataFrame, batchId: Long) =>
        if (!batchDF.isEmpty) {
          println(s"\n=== Streaming Batch $batchId — ${batchDF.count()} articles ===")
          batchDF.show(5)
          val jdbcProps = new java.util.Properties()
          jdbcProps.setProperty("user", "postgres")
          jdbcProps.setProperty("password", "VOTRE_MOT_DE_PASSE")
          jdbcProps.setProperty("driver", "org.postgresql.Driver")
          batchDF.write.mode("append")
            .jdbc(jdbcUrl, "articles", jdbcProps)
          println(s"Batch $batchId saved to PostgreSQL")
        }
      }
      .option("checkpointLocation", "data/checkpoint/articles")
      .start()

    val trendsQuery = trendsDF
      .writeStream
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .foreachBatch { (batchDF: org.apache.spark.sql.DataFrame, batchId: Long) =>
        if (!batchDF.isEmpty) {
          val jdbcProps = new java.util.Properties()
          jdbcProps.setProperty("user", "postgres")
          jdbcProps.setProperty("password", "imanlachhab")
          jdbcProps.setProperty("driver", "org.postgresql.Driver")
          batchDF.write.mode("overwrite")
            .jdbc(jdbcUrl, "trend_scores", jdbcProps)
          println(s"Trends updated in PostgreSQL")
        }
      }
      .option("checkpointLocation", "data/checkpoint/trends")
      .start()

    println("=== TrendPulse Streaming started ===")
    println("Watching: data/input/")
    println("Writing to: PostgreSQL")
    println("Press Ctrl+C to stop")

    spark.streams.awaitAnyTermination()
  }
}