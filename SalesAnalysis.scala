import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import scala.io.StdIn

object SalesAnalysis {
  def main(args: Array[String]): Unit = {
    val input = args.find(_ != "--inspect").getOrElse("data/sales.csv")
    val spark = SparkSession.builder().appName("Retail Sales Analysis").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    try {
      val raw = spark.read.option("header", "true").csv(input)
      println("Input schema and first rows")
      raw.printSchema()
      raw.show(5, truncate = false)

      val textFields = Seq("transaction_id", "product_name", "category", "store_location")
      val cleaned = textFields.foldLeft(raw) { (df, name) =>
        df.withColumn(name, nullif(trim(col(name)), lit("")))
      }
      val typed = cleaned.selectExpr(
        "*",
        "try_cast(quantity_sold as int) as units",
        "try_cast(unit_price as decimal(12,2)) as price_inr",
        "try_cast(transaction_date as date) as sale_date"
      )
      val checked = typed.withColumn(
        "issues",
        concat_ws(
          "; ",
          when(col("transaction_id").isNull, "missing transaction ID"),
          when(col("product_name").isNull, "missing product"),
          when(col("category").isNull, "missing category"),
          when(col("store_location").isNull, "missing store location"),
          when(col("units").isNull || col("units") <= 0, "missing or invalid quantity"),
          when(col("price_inr").isNull || col("price_inr") <= 0, "missing or invalid price"),
          when(col("sale_date").isNull, "missing or invalid date")
        )
      )

      val rejected = checked.filter(col("issues") =!= "")
      val rejectedCount = rejected.count()
      println(s"Rejected records: $rejectedCount")
      rejected.select("transaction_id", "issues").orderBy("transaction_id")
        .show(Math.toIntExact(rejectedCount), truncate = false)

      val sales = checked.filter(col("issues") === "")
        .select("transaction_id", "product_name", "category", "store_location",
          "units", "price_inr", "sale_date")
        .withColumn("sales_inr", col("units") * col("price_inr"))
      val validCount = sales.count()
      println(s"Valid transactions: $validCount")
      sales.printSchema()
      sales.orderBy("transaction_id").show(Math.toIntExact(validCount), truncate = false)

      val jobGroup = "category-revenue"
      sc.setJobGroup(jobGroup, "Category revenue with a DataFrame")
      val tracker = sc.statusTracker
      val before = tracker.getJobIdsForGroup(jobGroup).toSet
      val categoryRevenue = sales.groupBy("category")
        .agg(sum("sales_inr").as("revenue_inr"))
        .orderBy("category")
      val afterTransform = tracker.getJobIdsForGroup(jobGroup).toSet -- before
      println(s"New jobs after defining category transformations: ${afterTransform.size}")
      categoryRevenue.explain("extended")
      val categoryRows = categoryRevenue.collect()
      val afterAction = tracker.getJobIdsForGroup(jobGroup).toSet -- before
      println(s"New jobs after collecting category revenue: ${afterAction.size}")
      sc.clearJobGroup()

      println("Revenue by category")
      categoryRows.foreach(row => println(s"${row.getString(0)}: INR ${row.getDecimal(1)}"))
      val tableTotals = categoryRows.map(row => row.getString(0) -> BigDecimal(row.getDecimal(1))).toMap
      println(s"Total revenue: INR ${tableTotals.values.sum}")

      println("Top five products by units sold")
      sales.groupBy("product_name").agg(sum("units").as("total_units"))
        .orderBy(desc("total_units"), asc("product_name")).show(5, truncate = false)

      println("Revenue by store location")
      sales.groupBy("store_location").agg(sum("sales_inr").as("revenue_inr"))
        .orderBy(desc("revenue_inr"), asc("store_location")).show(truncate = false)

      println("Transactions above INR 10,000")
      val highValue = sales.filter(col("sales_inr") > 10000)
        .orderBy(desc("sales_inr"), asc("transaction_id"))
      highValue.show(Math.toIntExact(highValue.count()), truncate = false)

      val rddTotals = sales.select("category", "sales_inr").rdd
        .map(row => row.getString(0) -> BigDecimal(row.getDecimal(1)))
        .reduceByKey(_ + _)
        .collectAsMap()
      require(rddTotals == tableTotals, "RDD and DataFrame category totals differ")
      println("RDD and DataFrame category totals agree.")

      if (args.contains("--inspect")) {
        sc.uiWebUrl.foreach(url => println(s"Spark UI: $url"))
        StdIn.readLine("Press Enter to stop Spark.\n")
      }
    } finally {
      spark.stop()
    }
  }
}
