import argparse

from pyspark.sql import SparkSession, functions as F


def analyze(spark, input_path):
    raw = spark.read.option("header", True).csv(input_path)
    print("Input schema and first rows")
    raw.printSchema()
    raw.show(5, truncate=False)

    for name in ("transaction_id", "product_name", "category", "store_location"):
        raw = raw.withColumn(name, F.nullif(F.trim(F.col(name)), F.lit("")))
    typed = raw.selectExpr(
        "*",
        "try_cast(quantity_sold as int) as units",
        "try_cast(unit_price as decimal(12,2)) as price_inr",
        "try_cast(transaction_date as date) as sale_date",
    )
    validation = {
        "missing transaction ID": F.col("transaction_id").isNull(),
        "missing product": F.col("product_name").isNull(),
        "missing category": F.col("category").isNull(),
        "missing store location": F.col("store_location").isNull(),
        "missing or invalid quantity": F.col("units").isNull() | (F.col("units") <= 0),
        "missing or invalid price": F.col("price_inr").isNull() | (F.col("price_inr") <= 0),
        "missing or invalid date": F.col("sale_date").isNull(),
    }
    checked = typed.withColumn(
        "issues", F.concat_ws("; ", *(F.when(test, message) for message, test in validation.items()))
    )
    rejected = checked.filter(F.col("issues") != "")
    print(f"Rejected records: {rejected.count()}")
    rejected.select("transaction_id", "issues").orderBy("transaction_id").show(truncate=False)

    sales = checked.filter(F.col("issues") == "").select(
        "transaction_id", "product_name", "category", "store_location", "units", "price_inr", "sale_date"
    ).withColumn("sales_inr", F.col("units") * F.col("price_inr"))
    print("Validated schema and total sales per transaction")
    sales.printSchema()
    sales.orderBy("transaction_id").show(sales.count(), truncate=False)

    context = spark.sparkContext
    context.setJobGroup("category-revenue", "Category revenue with a DataFrame")
    tracker = context.statusTracker()
    before = set(tracker.getJobIdsForGroup("category-revenue"))
    category = sales.groupBy("category").agg(F.sum("sales_inr").alias("revenue_inr")).orderBy("category")
    print(f"New jobs after defining category transformations: "
          f"{len(set(tracker.getJobIdsForGroup('category-revenue')) - before)}")
    print("Category query execution plan")
    category.explain(mode="extended")
    print("Revenue by category")
    category_result = category.collect()
    for row in category_result:
        print(f"{row.category}: INR {row.revenue_inr:,.2f}")
    print(f"New jobs after collecting category revenue: "
          f"{len(set(tracker.getJobIdsForGroup('category-revenue')) - before)}")
    for key in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
        context.setLocalProperty(key, None)

    print("Top five products by units sold")
    sales.groupBy("product_name").agg(F.sum("units").alias("total_units")).orderBy(
        F.desc("total_units"), "product_name"
    ).show(5)
    print("Revenue by store location")
    sales.groupBy("store_location").agg(F.sum("sales_inr").alias("revenue_inr")).orderBy(
        F.desc("revenue_inr"), "store_location"
    ).show()
    print("Transactions above INR 10,000")
    filtered = sales.filter(F.col("sales_inr") > 10000).orderBy(F.desc("sales_inr"), "transaction_id")
    filtered.show(filtered.count(), truncate=False)

    rdd_totals = (
        sales.select("category", "sales_inr").rdd
        .map(lambda row: (row.category, row.sales_inr))
        .reduceByKey(lambda left, right: left + right)
        .collectAsMap()
    )
    assert rdd_totals == {row.category: row.revenue_inr for row in category_result}
    print("RDD and DataFrame category totals agree.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/sales.csv")
    parser.add_argument("--inspect", action="store_true")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Retail Sales Analysis").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        analyze(spark, args.input)
        if args.inspect:
            print(f"Spark UI: {spark.sparkContext.uiWebUrl}", flush=True)
            input("Press Enter to stop Spark.\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
