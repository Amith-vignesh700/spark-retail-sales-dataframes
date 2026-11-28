# Retail sales analysis using Spark DataFrames

Assignment 2 · PySpark 4.0.2

## Run the program

Use Java 17 or 21 and Python 3.9 or newer. From the repository root, run:

```sh
python -m pip install -r requirements.txt
spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=4 sales_analysis.py
```

Add `--inspect` after the script name to keep the Spark UI open until you press Enter. Add `--input path/to/sales.csv` to run another CSV with the same columns.

## Data and calculations

The included [sales CSV](data/sales.csv) contains fictional transactions in INR. The program checks missing fields and validates types and values. It reports rejected rows and calculates transaction revenue as units sold × unit price for the valid rows. The top five products are ranked by units sold, with product name breaking ties. The high-value filter uses a strict INR 10,000 threshold, so TX018, which totals exactly INR 10,000, is excluded. The data provides sales revenue and volume. Product profit would require a unit cost column.

The run validated 24 transactions and rejected four. The rejected rows had a missing location (TX025), a negative quantity (TX026), a nonnumeric price (TX027), and an invalid date (TX028). The valid transactions generated INR 398,351.50.

| Category | Revenue (INR) |
|---|---:|
| Accessories | 87,703.00 |
| Audio | 83,150.00 |
| Displays | 227,498.50 |

Noida earned INR 161,200.00, followed by Delhi at INR 150,250.00 and Gurugram at INR 86,901.50. USB Hub led by units sold (25), followed by Mouse (24), Headphones (19), Keyboard (19), and Webcam (15).

[Execution output](results/output.txt) includes input and typed schemas, validation, all valid transaction totals, all rankings and summaries, high-value transactions, and the category query plan.

## RDD and DataFrame execution

| Feature | RDD | DataFrame |
|---|---|---|
| Data | Category and decimal revenue pairs | Named, typed columns |
| Aggregation | Python `map` and `reduceByKey` | Spark SQL `groupBy` and `sum` |
| Execution | Python workers run pair operations, and Spark schedules partition dependencies | Catalyst plans column projections, partial aggregation, a key-based exchange and final aggregation |
| Check | Collected category totals | The program asserts that every category total agrees with the RDD result |

The category transformations build a plan. The job count for the category job group remains zero until an action runs. The Spark UI Jobs view shows the category action's jobs. A job's DAG shows its stage dependencies, and the corresponding SQL / DataFrame execution page shows physical operators. With Adaptive Query Execution enabled, the physical plan can coalesce small shuffle partitions using runtime statistics.

In the recorded run, calling `collect` on the category DataFrame triggered four Spark jobs. The screenshots below show the completed jobs for that action, the DAG for its final job, and the matching SQL execution plan. The DAG marks earlier stages as skipped in the final job because their shuffle results were already available.

- [Spark UI Jobs tab](results/spark-jobs.png)
- [Category revenue job DAG](results/spark-job-dag.png)
- [Category revenue SQL execution plan](results/spark-sql-plan.png)
