from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, lower, upper, initcap, regexp_replace, when,
    current_date, datediff, round, concat_ws, split, lit,
    to_date, year, floor
)
from pyspark.sql.types import IntegerType, DoubleType
import logging


# ----------------------------
# Logging setup
# ----------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("employee_pipeline")


# ----------------------------
# Spark session
# ----------------------------
spark = SparkSession.builder \
    .appName("Employee Data Cleaning Pipeline") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.jars", "/home/jovyan/work/jars/postgresql-42.7.10.jar") \
    .getOrCreate()
# ----------------------------
# File paths
# ----------------------------
INPUT_PATH = "/home/jovyan/work/data/employees_raw.csv"
OUTPUT_PATH = "/home/jovyan/work/data/employees_cleaned.csv"


def load_data():
    logger.info("Reading raw employee CSV...")
    df = spark.read.csv(INPUT_PATH, header=True, inferSchema=True)
    logger.info(f"Raw record count: {df.count()}")
    return df


def clean_and_transform(df):
    logger.info("Starting cleaning and transformation steps...")

    # ----------------------------
    # Trim string columns
    # ----------------------------
    string_cols = [
        "first_name", "last_name", "email", "job_title", "department",
        "address", "city", "state", "zip_code", "status"
    ]

    for c in string_cols:
        df = df.withColumn(c, trim(col(c)))

    # ----------------------------
    # Remove duplicate employee IDs
    # ----------------------------
    before_dedup = df.count()
    df = df.dropDuplicates(["employee_id"])
    after_dedup = df.count()
    logger.info(f"Removed {before_dedup - after_dedup} duplicate records based on employee_id")

    # ----------------------------
    # Standardize dates
    # ----------------------------
    df = df.withColumn("hire_date", to_date(col("hire_date"), "yyyy-MM-dd"))
    df = df.withColumn("birth_date", to_date(col("birth_date"), "yyyy-MM-dd"))

    # ----------------------------
    # Handle missing values for critical columns
    # ----------------------------
    df = df.filter(
        col("employee_id").isNotNull() &
        col("first_name").isNotNull() &
        col("last_name").isNotNull() &
        col("email").isNotNull() &
        col("hire_date").isNotNull()
    )

    # ----------------------------
    # Name standardization
    # ----------------------------
    df = df.withColumn("first_name", initcap(lower(col("first_name"))))
    df = df.withColumn("last_name", initcap(lower(col("last_name"))))

    # ----------------------------
    # Email cleanup
    # ----------------------------
    df = df.withColumn("email", lower(trim(col("email"))))

    email_regex = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
    df = df.withColumn(
        "email",
        when(col("email").rlike(email_regex), col("email")).otherwise(None)
    )

    # Drop rows where email becomes invalid
    df = df.filter(col("email").isNotNull())

    # ----------------------------
    # Salary cleaning
    # ----------------------------
    df = df.withColumn("salary", regexp_replace(col("salary"), r"[\$,]", ""))
    df = df.withColumn("salary", trim(col("salary")))
    df = df.withColumn("salary", col("salary").cast(DoubleType()))

    # ----------------------------
    # Department / Status standardization
    # ----------------------------
    df = df.withColumn("department", initcap(lower(col("department"))))
    df = df.withColumn("status", initcap(lower(col("status"))))

    # ----------------------------
    # State standardization
    # ----------------------------
    df = df.withColumn("state", upper(col("state")))

    # ----------------------------
    # Zip code cleanup
    # ----------------------------
    df = df.withColumn("zip_code", trim(col("zip_code")))
    df = df.withColumn("zip_code", regexp_replace(col("zip_code"), r"[^A-Za-z0-9]", ""))

    # Truncate overly long zip codes to fit DB schema
    df = df.withColumn(
        "zip_code",
        when(col("zip_code").isNotNull(), col("zip_code").substr(1, 10)).otherwise(None)
    )
    # ----------------------------
    # Remove future hire dates
    # ----------------------------
    future_count = df.filter(col("hire_date") > current_date()).count()
    logger.info(f"Rows with future hire_date removed: {future_count}")

    df = df.filter(col("hire_date") <= current_date())

    # ----------------------------
    # Age calculation
    # ----------------------------
    df = df.withColumn(
        "age",
        floor(datediff(current_date(), col("birth_date")) / 365.25).cast(IntegerType())
    )

    # ----------------------------
    # Tenure calculation
    # ----------------------------
    df = df.withColumn(
        "tenure_years",
        round(datediff(current_date(), col("hire_date")) / 365.25, 1)
    )

    # ----------------------------
    # Salary bands
    # ----------------------------
    df = df.withColumn(
        "salary_band",
        when(col("salary") < 50000, "Junior")
        .when((col("salary") >= 50000) & (col("salary") <= 80000), "Mid")
        .when(col("salary") > 80000, "Senior")
        .otherwise("Unknown")
    )

    # ----------------------------
    # Data enrichment
    # ----------------------------
    df = df.withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name")))
    df = df.withColumn("email_domain", split(col("email"), "@").getItem(1))

    # ----------------------------
    # Optional cleanup defaults
    # ----------------------------
    df = df.fillna({
        "job_title": "Unknown",
        "department": "Unknown",
        "address": "Not Available",
        "city": "Unknown",
        "state": "NA",
        "zip_code": "Unknown",
        "status": "Active"
    })

    # ----------------------------
    # Reorder columns
    # ----------------------------
    final_columns = [
        "employee_id", "first_name", "last_name", "full_name", "email",
        "email_domain", "hire_date", "job_title", "department", "salary",
        "salary_band", "manager_id", "address", "city", "state", "zip_code",
        "birth_date", "age", "tenure_years", "status"
    ]

    df = df.select(*final_columns)

    logger.info(f"Final cleaned record count: {df.count()}")
    return df


def save_output(df):
    logger.info("Writing cleaned output to CSV...")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(OUTPUT_PATH)
    logger.info(f"Cleaned data saved to: {OUTPUT_PATH}")

def load_to_postgres(df):
    logger.info("Loading data into PostgreSQL...")

    jdbc_url = "jdbc:postgresql://postgres:5432/employee_db"

    connection_properties = {
        "user": "admin",
        "password": "admin123",
        "driver": "org.postgresql.Driver"
    }

    df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "employees_clean") \
        .option("user", connection_properties["user"]) \
        .option("password", connection_properties["password"]) \
        .option("driver", connection_properties["driver"]) \
        .mode("append") \
        .save()

    logger.info("Data successfully loaded into PostgreSQL.")
    
    
def main():
    try:
        df = load_data()
        cleaned_df = clean_and_transform(df)

        logger.info("Preview of cleaned data:")
        cleaned_df.show(10, truncate=False)

        save_output(cleaned_df)

        load_to_postgres(cleaned_df)

        logger.info("Pipeline completed successfully.")

    except Exception as e:
        logger.exception(f"Pipeline failed: {str(e)}")
        raise


if __name__ == "__main__":
    main()