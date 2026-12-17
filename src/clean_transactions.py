
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType, IntegerType

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

S3_ENDPOINT = "http://rustfs:9000"
S3_ACCESS_KEY = "dataops"
S3_SECRET_KEY = "Ankara06"

S3_BUCKET = "dataops-bronze"
S3_OBJECT = "raw/dirty_store_transactions.csv"
S3_PATH = f"s3a://{S3_BUCKET}/{S3_OBJECT}"

POSTGRES_URL = "jdbc:postgresql://postgres:5432/traindb"
POSTGRES_TABLE = "public.clean_data_transactions"

POSTGRES_PROPERTIES = {
    "user": "train",
    "password": "train",
    "driver": "org.postgresql.Driver"
}


# --------------------------------------------------
# 2. SPARK SESSION
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("DataOps-Dirty-Transactions-Cleaning")
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        S3_ENDPOINT
    )
    .config(
        "spark.hadoop.fs.s3a.access.key",
        S3_ACCESS_KEY
    )
    .config(
        "spark.hadoop.fs.s3a.secret.key",
        S3_SECRET_KEY
    )
    .config(
        "spark.hadoop.fs.s3a.path.style.access",
        "true"
    )
    .config(
        "spark.hadoop.fs.s3a.connection.ssl.enabled",
        "false"
    )
    .config(
        "spark.hadoop.fs.s3a.impl",
        "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.5"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# 3. READ RAW DATA FROM RUSTFS
# --------------------------------------------------

print("\n[1] Reading raw data from RustFS...")

raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("mode", "PERMISSIVE")
    .csv(S3_PATH)
)

print("Raw row count:", raw.count())
raw.printSchema()


# --------------------------------------------------
# 4. DATA CLEANING
# --------------------------------------------------

print("\n[2] Cleaning data...")

# Remove leading/trailing whitespace from text columns.
text_columns = [
    "STORE_ID",
    "STORE_LOCATION",
    "PRODUCT_CATEGORY",
    "PRODUCT_ID",
    "MRP",
    "CP",
    "DISCOUNT",
    "SP",
    "Date"
]

clean = raw

for column in text_columns:
    clean = clean.withColumn(
        column,
        F.trim(F.col(column))
    )

# Normalize store locations.
# Example: "New York!" -> "New York"
clean = clean.withColumn(
    "STORE_LOCATION",
    F.regexp_replace(
        F.col("STORE_LOCATION"),
        r"[^A-Za-z ]+$",
        ""
    )
)

# Clean and cast product ID.
clean = clean.withColumn(
    "PRODUCT_ID",
    F.regexp_replace(
        F.col("PRODUCT_ID"),
        r"[^0-9]",
        ""
    ).cast(IntegerType())
)

# Convert monetary columns to decimal.
for column in ["MRP", "CP", "DISCOUNT", "SP"]:
    clean = clean.withColumn(
        column,
        F.regexp_replace(
            F.col(column),
            r"[$, ]",
            ""
        ).cast(DecimalType(12, 2))
    )

# Convert date.
clean = clean.withColumn(
    "Date",
    F.to_date(F.col("Date"), "yyyy-MM-dd")
)

# Remove rows with missing critical fields.
required_columns = [
    "STORE_ID",
    "STORE_LOCATION",
    "PRODUCT_CATEGORY",
    "PRODUCT_ID",
    "MRP",
    "CP",
    "DISCOUNT",
    "SP",
    "Date"
]

before_filter = clean.count()

clean = clean.dropna(
    subset=required_columns
)

after_filter = clean.count()

print("Rows removed due to missing/invalid required values:",
      before_filter - after_filter)

# Remove negative prices.
clean = clean.filter(
    (F.col("MRP") >= 0) &
    (F.col("CP") >= 0) &
    (F.col("DISCOUNT") >= 0) &
    (F.col("SP") >= 0)
)

# Remove exact duplicate records.
before_dedup = clean.count()

clean = clean.dropDuplicates()

after_dedup = clean.count()

print("Duplicate rows removed:", before_dedup - after_dedup)


# --------------------------------------------------
# 5. DATA QUALITY CHECKS
# --------------------------------------------------

print("\n[3] Data quality checks...")

# Check selling price calculation:
# SP = MRP - DISCOUNT

clean = clean.withColumn(
    "PRICE_RULE_VALID",
    F.abs(
        F.col("SP") -
        (F.col("MRP") - F.col("DISCOUNT"))
    ) <= F.lit(0.01)
)

invalid_price_rows = clean.filter(
    ~F.col("PRICE_RULE_VALID")
).count()

print("Invalid price calculation rows:", invalid_price_rows)

# Keep the business data and remove the temporary quality column.
clean = clean.drop("PRICE_RULE_VALID")

print("Final cleaned row count:", clean.count())

print("\nCleaned data sample:")
clean.show(10, truncate=False)

print("\nCleaned schema:")
clean.printSchema()


# --------------------------------------------------
# 6. WRITE CLEAN DATA TO POSTGRESQL
# --------------------------------------------------

print("\n[4] Writing cleaned data to PostgreSQL...")

(
    clean.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", POSTGRES_TABLE)
    .options(**POSTGRES_PROPERTIES)
    .mode("overwrite")
    .save()
)

print("Data successfully written to PostgreSQL.")


# --------------------------------------------------
# 7. VALIDATE POSTGRESQL LOAD
# --------------------------------------------------

print("\n[5] Validating PostgreSQL data...")

postgres_data = (
    spark.read
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", POSTGRES_TABLE)
    .options(**POSTGRES_PROPERTIES)
    .load()
)

source_count = clean.count()
target_count = postgres_data.count()

print("Spark cleaned row count:", source_count)
print("PostgreSQL row count:", target_count)

if source_count == target_count:
    print("SUCCESS: Row counts match.")
else:
    raise RuntimeError(
        "Data validation failed: source and target row counts differ."
    )

print("\nDataOps cleaning pipeline completed successfully.")

spark.stop()
