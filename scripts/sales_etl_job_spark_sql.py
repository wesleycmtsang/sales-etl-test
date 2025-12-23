import sys
import configparser
from pyspark.sql import SparkSession

def main(run_date, env):
    # Initiate Spark Session
    spark = SparkSession.builder \
        .appName("SalesETLJob") \
        .master("spark://spark-master:7077") \
        .getOrCreate()
    
    # Load config.ini
    config = configparser.ConfigParser()
    config.read("/opt/spark-apps/sales-etl-test/conf/config.ini")
    if env == 'prod':
        hdfs_dir = config["prod"]["hdfs_dir"]
    else:
        hdfs_dir = config["dev"]["hdfs_dir"]
    sales_path = f"{hdfs_dir}input/sales.csv"
    products_path = f"{hdfs_dir}input/products.json"

    # Input file paths
    df_sales = spark.read.option("header", True).csv(sales_path)
    df_products = spark.read.json(products_path)

    # Register temp views
    df_sales.createOrReplaceTempView("sales_raw")
    df_products.createOrReplaceTempView("products_raw")

    # Clean sales data
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW sales_clean AS
        SELECT
            sale_id,
            product_id,
            CAST(quantity AS INT) AS quantity,
            date
        FROM sales_raw
        WHERE quantity IS NOT NULL
    """)

    # Join and classify sale value based on order total price
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW sales_enriched AS
        SELECT
            s.sale_id,
            s.product_id,
            s.quantity,
            p.unit_price,
            s.quantity * p.unit_price AS total_price,
            CASE
                WHEN s.quantity * p.unit_price >= 1000 THEN 'High'
                WHEN s.quantity * p.unit_price >= 300 THEN 'Medium'
                ELSE 'Low'
            END AS sale_value_category
        FROM sales_clean s
        JOIN products_raw p
        ON s.product_id = p.product_id
    """)

    # Final output DataFrame
    df_output = spark.sql("""
        SELECT sale_id, product_id, quantity, total_price, sale_value_category
        FROM sales_enriched
    """)

    # Output path with dynamic date
    output_csv_path = f"{hdfs_dir}output/csv/{run_date}"
    output_parquet_path = f"{hdfs_dir}output/parquet/{run_date}"

    # Write output
    df_output.write.mode("overwrite").option("header", True).csv(output_csv_path)
    df_output.write.mode("overwrite").parquet(output_parquet_path)

    # Stop Spark Session
    print(f"Job completed for {run_date}")
    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Two parameters required: run_date(<YYYY-MM-DD>) and env('dev' or 'prod')")
        sys.exit(1)

    run_date = sys.argv[1]
    env = sys.argv[2]
    main(run_date, env)
