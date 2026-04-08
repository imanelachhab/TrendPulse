import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Main {
  def main(args: Array[String]): Unit = {

    System.setProperty("hadoop.home.dir", "C:\\hadoop")

    val spark = SparkSession.builder()
      .appName("TrendPulse")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // ══════════════════════════════════════════
    // STEP 1 : INGESTION
    // ══════════════════════════════════════════
    val rss = spark.read.option("header", "true")
      .option("encoding", "UTF-8").csv("data/rss.csv")
    val gdelt = spark.read.option("header", "true")
      .option("encoding", "UTF-8").csv("data/gdelt.csv")

    println("=== STEP 1 - Ingestion ===")
    println("RSS articles   : " + rss.count())
    println("GDELT articles : " + gdelt.count())

    // ══════════════════════════════════════════
    // STEP 2 : CLEANING
    // ══════════════════════════════════════════
    def cleanDf(df: org.apache.spark.sql.DataFrame) = df
      .filter(length(col("title")) > 15)
      .filter(!lower(col("title")).rlike("^http|www\\."))
      .filter(!col("title").rlike("^[0-9\\.]+$"))
      .filter(size(split(col("title"), " ")) >= 3)
      .dropDuplicates("title")
      .na.fill("general", Seq("category"))
      .na.fill("UN", Seq("country"))
      .na.fill("0", Seq("views"))

    val rssClean   = cleanDf(rss)
    val gdeltClean = cleanDf(gdelt)

    println("\n=== STEP 2 - After cleaning ===")
    println("RSS clean   : " + rssClean.count())
    println("GDELT clean : " + gdeltClean.count())

    // ══════════════════════════════════════════
    // STEP 3 : TRANSFORMATION — NOUVEAUX ATTRIBUTS
    // ══════════════════════════════════════════
    def enrichDf(df: org.apache.spark.sql.DataFrame) = df
      .withColumn("published_ts",
        to_timestamp(col("published_at"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("hour",        hour(col("published_ts")))
      .withColumn("day_of_week", dayofweek(col("published_ts")))
      .withColumn("title_length", length(col("title")))
      .withColumn("is_breaking",
        (unix_timestamp() - unix_timestamp(col("published_ts"))) < 7200)

    val rssEnriched   = enrichDf(rssClean)
    val gdeltEnriched = enrichDf(gdeltClean)

    println("\n=== STEP 3 - New attributes added ===")
    rssEnriched.select("title", "category", "hour", "is_breaking").show(5)

    // ══════════════════════════════════════════
    // STEP 4 : JOINTURE RSS + GDELT PAR PAYS
    // ══════════════════════════════════════════
    println("\n=== STEP 4 - Join RSS + GDELT by country ===")

    val rssAgg = rssEnriched
      .groupBy("country")
      .agg(count("*").alias("rss_count"))

    val gdeltAgg = gdeltEnriched
      .groupBy("country")
      .agg(count("*").alias("gdelt_count"))

    val joined = rssAgg.join(gdeltAgg, Seq("country"), "inner")
      .withColumn("total_coverage", col("rss_count") + col("gdelt_count"))
      .orderBy(desc("total_coverage"))

    println("Countries covered by BOTH RSS and GDELT:")
    joined.select("country", "rss_count", "gdelt_count", "total_coverage").show()

    // ══════════════════════════════════════════
    // STEP 5 : TREND SCORE
    // ══════════════════════════════════════════
    val stopwords = Array(
      "the", "and", "for", "with", "that", "this", "from", "have",
      "will", "are", "was", "were", "has", "had", "its", "their",
      "about", "after", "also", "been", "but", "can", "could",
      "into", "more", "not", "over", "says", "than", "they",
      "what", "when", "who", "would", "your", "before",
      "les", "des", "une", "pour", "dans", "sur", "qui", "que",
      "par", "pas", "plus", "est", "son", "ses", "aux", "avec",
      "comme", "tout", "mais", "elle", "leur", "bien", "dont"
    )

    val dfWords = rssEnriched
      .withColumn("words", split(lower(col("title")), " "))
      .withColumn("word", explode(col("words")))
      .withColumn("word", regexp_replace(col("word"), "[^a-zA-ZÀ-ÿ]", ""))
      .filter(length(col("word")) > 3)
      .filter(!col("word").isin(stopwords: _*))

    val trendScores = dfWords
      .groupBy("word", "category")
      .agg(
        count("*").alias("frequency"),
        countDistinct("source").alias("source_count")
      )
      .withColumn("trend_score", col("frequency") * col("source_count"))
      .orderBy(desc("trend_score"))

    println("\n=== STEP 5 - Top 20 Trending Topics ===")
    trendScores.show(20)

    println("\n=== STEP 5 - Breaking news ===")
    rssEnriched.filter(col("is_breaking") === true)
      .select("title", "source", "category", "hour")
      .show(10)

    println("\n=== STEP 5 - Peak hours ===")
    rssEnriched.filter(col("hour").isNotNull)
      .groupBy("hour").count()
      .orderBy(desc("count")).show(10)

    println("\n=== STEP 5 - Articles by category ===")
    rssEnriched.groupBy("category").count()
      .orderBy(desc("count")).show()

    // ══════════════════════════════════════════
    // STEP 6 : STOCKAGE POSTGRESQL
    // ══════════════════════════════════════════
    println("\n=== STEP 6 - Saving to PostgreSQL ===")

    val jdbcUrl = "jdbc:postgresql://localhost:5432/trendpulse"
    val jdbcProps = new java.util.Properties()
    jdbcProps.setProperty("user", "postgres")
    jdbcProps.setProperty("password", "imanlachhab")
    jdbcProps.setProperty("driver", "org.postgresql.Driver")

    rssEnriched
      .select("title", "source", "source_type", "category",
              "country", "published_at", "views",
              "hour", "day_of_week", "is_breaking")
      .write.mode("append")
      .jdbc(jdbcUrl, "articles", jdbcProps)

    trendScores
      .write.mode("overwrite")
      .jdbc(jdbcUrl, "trend_scores", jdbcProps)

    joined
      .write.mode("overwrite")
      .jdbc(jdbcUrl, "country_coverage", jdbcProps)

    println("=== STEP 6 - All data saved in PostgreSQL ===")

    // ══════════════════════════════════════════
    // STEP 7 : AI SUMMARY (BART)
    // ══════════════════════════════════════════
    println("\n=== STEP 7 - Generating AI Summary ===")
    val process = new ProcessBuilder(
      "python", "C:/projets/trendpulse/data/summarize.py"
    ).inheritIO().start()
    process.waitFor()
    println("=== STEP 7 - Done ===")

    spark.stop()
  }
}