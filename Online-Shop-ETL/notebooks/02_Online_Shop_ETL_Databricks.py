# Databricks notebook source

display(spark.sql("SHOW CATALOGS"))


# COMMAND ----------

# Create project schema
spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.online_shop_etl
""")

# Create volume for uploaded Parquet files
spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.online_shop_etl.etl_files
""")

# Verify
display(spark.sql("""
SHOW SCHEMAS IN workspace
"""))

display(spark.sql("""
SHOW VOLUMES IN workspace.online_shop_etl
"""))

# COMMAND ----------

display(dbutils.fs.ls(
    "/Volumes/workspace/online_shop_etl/etl_files/"
))

# COMMAND ----------

base_path = "/Volumes/workspace/online_shop_etl/etl_files/"

clean_orders = spark.read.parquet(base_path + "clean_orders.parquet")
clean_weather = spark.read.parquet(base_path + "clean_weather.parquet")

fact_orders = spark.read.parquet(base_path + "fact_orders.parquet")
dim_customer = spark.read.parquet(base_path + "dim_customer.parquet")
dim_date = spark.read.parquet(base_path + "dim_date.parquet")
dim_category = spark.read.parquet(base_path + "dim_category.parquet")

incremental_fact_orders = spark.read.parquet(
    base_path + "incremental_fact_orders.parquet"
)

print("Clean orders:", clean_orders.count())
print("Weather:", clean_weather.count())
print("Fact orders:", fact_orders.count())
print("Customers:", dim_customer.count())
print("Dates:", dim_date.count())
print("Categories:", dim_category.count())
print("Incremental orders:", incremental_fact_orders.count())

# COMMAND ----------

tables = {
    "clean_orders": clean_orders,
    "clean_weather": clean_weather,
    "fact_orders": fact_orders,
    "dim_customer": dim_customer,
    "dim_date": dim_date,
    "dim_category": dim_category
}

for name, df in tables.items():
    df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"workspace.online_shop_etl.{name}")

print("All 6 Delta tables created successfully!")

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN workspace.online_shop_etl
"""))

# COMMAND ----------

for name in [
    "clean_orders",
    "clean_weather",
    "fact_orders",
    "dim_customer",
    "dim_date",
    "dim_category"
]:
    count = spark.table(
        f"workspace.online_shop_etl.{name}"
    ).count()

    print(f"{name}: {count}")

# COMMAND ----------

from delta.tables import DeltaTable

target = DeltaTable.forName(
    spark,
    "workspace.online_shop_etl.fact_orders"
)

target.alias("t").merge(
    incremental_fact_orders.alias("s"),
    "t.order_id = s.order_id"
).whenMatchedUpdateAll(
).whenNotMatchedInsertAll(
).execute()

print("Incremental MERGE completed!")

# COMMAND ----------

display(
    spark.sql("""
        DESCRIBE HISTORY workspace.online_shop_etl.fact_orders
    """)
)

# COMMAND ----------

# Original table before incremental MERGE
version_0 = spark.read \
    .option("versionAsOf", 0) \
    .table("workspace.online_shop_etl.fact_orders")

# Table after incremental MERGE
version_1 = spark.read \
    .option("versionAsOf", 1) \
    .table("workspace.online_shop_etl.fact_orders")

print("Version 0 rows:", version_0.count())
print("Version 1 rows:", version_1.count())

print("\nVersion 0 sample:")
display(version_0.limit(5))

print("\nVersion 1 sample:")
display(version_1.limit(5))

# COMMAND ----------

from pyspark.sql.functions import col

changed_records = (
    version_0.alias("old")
    .join(
        version_1.alias("new"),
        on="order_id",
        how="inner"
    )
    .filter(
        (col("old.amount") != col("new.amount")) |
        (col("old.status") != col("new.status")) |
        (col("old.quantity") != col("new.quantity"))
    )
)

print("Records with changed business values:", changed_records.count())

# COMMAND ----------

from pyspark.sql.functions import (
    date_format,
    sum,
    count,
    avg,
    round
)

fact = spark.table("workspace.online_shop_etl.fact_orders")

gold_monthly_sales = (
    fact
    .withColumn(
        "month",
        date_format(
            # Convert date_key (yyyyMMdd) to a date
            __import__("pyspark.sql.functions", fromlist=["to_date"]).to_date(
                fact.date_key.cast("string"),
                "yyyyMMdd"
            ),
            "yyyy-MM"
        )
    )
    .groupBy("month", "city")
    .agg(
        round(sum("amount"), 2).alias("revenue"),
        count("order_id").alias("order_count"),
        round(avg("amount"), 2).alias("average_order_value")
    )
)

gold_monthly_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.online_shop_etl.gold_monthly_sales")

display(gold_monthly_sales.orderBy("month", "city"))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.online_shop_etl.gold_category_mix
# MAGIC USING DELTA
# MAGIC AS
# MAGIC WITH monthly_category AS (
# MAGIC     SELECT
# MAGIC         date_format(
# MAGIC             to_date(CAST(f.date_key AS STRING), 'yyyyMMdd'),
# MAGIC             'yyyy-MM'
# MAGIC         ) AS month,
# MAGIC         c.category,
# MAGIC         SUM(f.amount) AS category_revenue
# MAGIC     FROM workspace.online_shop_etl.fact_orders f
# MAGIC     JOIN workspace.online_shop_etl.dim_category c
# MAGIC         ON f.category_key = c.category_key
# MAGIC     GROUP BY
# MAGIC         date_format(
# MAGIC             to_date(CAST(f.date_key AS STRING), 'yyyyMMdd'),
# MAGIC             'yyyy-MM'
# MAGIC         ),
# MAGIC         c.category
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     month,
# MAGIC     category,
# MAGIC     ROUND(category_revenue, 2) AS category_revenue,
# MAGIC     ROUND(
# MAGIC         100.0 * category_revenue /
# MAGIC         SUM(category_revenue) OVER (PARTITION BY month),
# MAGIC         2
# MAGIC     ) AS revenue_share_pct
# MAGIC FROM monthly_category;

# COMMAND ----------

display(
    spark.table("workspace.online_shop_etl.gold_category_mix")
    .orderBy("month", "category")
)

# COMMAND ----------

print("CLEAN ORDERS:")
spark.table("workspace.online_shop_etl.clean_orders").printSchema()

print("\nFACT ORDERS:")
spark.table("workspace.online_shop_etl.fact_orders").printSchema()

print("\nDIM CATEGORY:")
spark.table("workspace.online_shop_etl.dim_category").printSchema()

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as spark_sum, count, max as spark_max,
    datediff, to_date, lit, coalesce, round as spark_round,
    row_number, when
)
from pyspark.sql.window import Window

# 1. Load tables
fact = spark.table("workspace.online_shop_etl.fact_orders")
customers = spark.table("workspace.online_shop_etl.dim_customer")
categories = spark.table("workspace.online_shop_etl.dim_category")
clean = spark.table("workspace.online_shop_etl.clean_orders")

# 2. Customer spending and order statistics
customer_stats = (
    fact.join(
        customers.select("customer_sk", "customer_id"),
        "customer_sk"
    )
    .groupBy("customer_id")
    .agg(
        spark_round(spark_sum("amount"), 2).alias("total_spend"),
        count("order_id").alias("number_of_orders"),
        spark_max(
            to_date(col("date_key").cast("string"), "yyyyMMdd")
        ).alias("last_order_date")
    )
    .withColumn(
        "days_since_last_order",
        datediff(lit("2026-10-24").cast("date"), col("last_order_date"))
    )
    .drop("last_order_date")
)

# 3. Favorite category (most orders)
category_counts = (
    fact.join(
        customers.select("customer_sk", "customer_id"),
        "customer_sk"
    )
    .join(categories, "category_key")
    .groupBy("customer_id", "category")
    .agg(count("order_id").alias("category_orders"))
)

window = Window.partitionBy("customer_id").orderBy(
    col("category_orders").desc(),
    col("category").asc()
)

favorite_category = (
    category_counts
    .withColumn("rank", row_number().over(window))
    .filter(col("rank") == 1)
    .select("customer_id", col("category").alias("favorite_category"))
)

# 4. App-order share
app_share = (
    clean.groupBy("customer_id")
    .agg(
        spark_round(
            100.0 * spark_sum(
                when(col("also_in_app") == True, 1).otherwise(0)
            ) / count("order_id"),
            2
        ).alias("app_order_share_pct")
    )
)

# 5. Combine into one row per customer
gold_customer_features = (
    customers.filter(col("is_current") == True)
    .select("customer_id")
    .dropDuplicates()
    .join(customer_stats, "customer_id", "left")
    .join(favorite_category, "customer_id", "left")
    .join(app_share, "customer_id", "left")
    .withColumn("total_spend", coalesce(col("total_spend"), lit(0.0)))
    .withColumn("number_of_orders", coalesce(col("number_of_orders"), lit(0)))
    .withColumn("app_order_share_pct", coalesce(col("app_order_share_pct"), lit(0.0)))
)

# 6. Save as Delta Gold table
gold_customer_features.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.online_shop_etl.gold_customer_features")

display(gold_customer_features.orderBy("customer_id"))

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as spark_sum, round as spark_round,
    when
)

fact = spark.table("workspace.online_shop_etl.fact_orders")

city_growth = (
    fact.filter(
        ((col("date_key") >= 20250101) & (col("date_key") <= 20251024)) |
        ((col("date_key") >= 20260101) & (col("date_key") <= 20261024))
    )
    .withColumn("year", (col("date_key") / 10000).cast("int"))
    .groupBy("city")
    .agg(
        spark_sum(
            when(col("year") == 2025, col("amount")).otherwise(0)
        ).alias("revenue_2025"),
        spark_sum(
            when(col("year") == 2026, col("amount")).otherwise(0)
        ).alias("revenue_2026")
    )
    .withColumn(
        "growth_pct",
        spark_round(
            (col("revenue_2026") - col("revenue_2025")) /
            col("revenue_2025") * 100,
            2
        )
    )
    .orderBy(col("growth_pct").desc())
)

display(city_growth)

# COMMAND ----------

spark.table("workspace.online_shop_etl.clean_weather").printSchema()

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, avg, sum as spark_sum,
    round as spark_round, when, to_date
)

fact = spark.table("workspace.online_shop_etl.fact_orders")
weather = spark.table("workspace.online_shop_etl.clean_weather")

# Count orders per city per day
daily_orders = (
    fact.filter(col("city").isin("Lahore", "Karachi", "Islamabad"))
    .groupBy("city", "date_key")
    .agg(count("order_id").alias("daily_orders"))
)

# Match daily orders with weather
rain_analysis = (
    weather
    .filter(col("city").isin("Lahore", "Karachi", "Islamabad"))
    .withColumn("date_key", 
        (to_date("date").cast("string").substr(1, 4).cast("int") * 10000) +
        (to_date("date").cast("string").substr(6, 2).cast("int") * 100) +
        to_date("date").cast("string").substr(9, 2).cast("int")
    )
    .join(daily_orders, ["city", "date_key"], "left")
    .fillna({"daily_orders": 0})
    .withColumn(
        "day_type",
        when(col("rain_mm") > 0, "Rainy").otherwise("Non-rainy")
    )
    .groupBy("city", "day_type")
    .agg(
        count("*").alias("number_of_days"),
        spark_round(avg("daily_orders"), 2).alias("average_daily_orders"),
        spark_sum("daily_orders").alias("total_orders")
    )
    .orderBy("city", "day_type")
)

display(rain_analysis)

# COMMAND ----------

from pyspark.sql.functions import (
    avg, count, sum as spark_sum,
    round as spark_round, col
)

fact = spark.table("workspace.online_shop_etl.fact_orders")
categories = spark.table("workspace.online_shop_etl.dim_category")

category_aov = (
    fact.join(categories, "category_key")
    .groupBy("category")
    .agg(
        spark_round(avg("amount"), 2).alias("average_order_value"),
        count("order_id").alias("order_count"),
        spark_round(spark_sum("amount"), 2).alias("total_revenue")
    )
    .orderBy(col("average_order_value").desc())
)

display(category_aov)

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as spark_sum, count, avg, max as spark_max,
    datediff, to_date, lit, when, round as spark_round
)
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

fact = spark.table("workspace.online_shop_etl.fact_orders")
dim_customer = spark.table("workspace.online_shop_etl.dim_customer")
dim_category = spark.table("workspace.online_shop_etl.dim_category")
clean = spark.table("workspace.online_shop_etl.clean_orders")

# Historical orders: before August 1, 2026
historical = (
    fact.filter(col("date_key") < 20260801)
    .join(
        dim_customer.select("customer_sk", "customer_id"),
        "customer_sk"
    )
)

# Customer historical features
features = (
    historical.groupBy("customer_id")
    .agg(
        spark_sum("amount").alias("total_spend"),
        count("order_id").alias("number_of_orders"),
        avg("amount").alias("average_order_value"),
        datediff(
            lit("2026-08-01"),
            to_date(
                spark_max(col("date_key").cast("string")),
                "yyyyMMdd"
            )
        ).alias("days_since_last_order"),
        count("category_key").alias("category_order_count")
    )
)

# Favorite category based on historical order count
category_counts = (
    historical.join(dim_category, "category_key")
    .groupBy("customer_id", "category")
    .agg(count("order_id").alias("category_count"))
)

w = Window.partitionBy("customer_id").orderBy(
    col("category_count").desc(), col("category").asc()
)

favorite = (
    category_counts
    .withColumn("rn", row_number().over(w))
    .filter(col("rn") == 1)
    .select("customer_id", col("category").alias("favorite_category"))
)

# Historical app-order share
app_features = (
    clean.filter(col("order_date") < lit("2026-08-01"))
    .groupBy("customer_id")
    .agg(
        avg(
            when(col("also_in_app"), 1.0).otherwise(0.0)
        ).alias("app_order_share")
    )
)

# Future orders: used ONLY for churn labels
future = (
    fact.filter(
        (col("date_key") >= 20260801) &
        (col("date_key") <= 20261024)
    )
    .join(
        dim_customer.select("customer_sk", "customer_id"),
        "customer_sk"
    )
    .groupBy("customer_id")
    .agg(count("order_id").alias("future_orders"))
)

# Combine features and labels
churn_features = (
    features
    .join(favorite, "customer_id", "left")
    .join(app_features, "customer_id", "left")
    .join(future, "customer_id", "left")
    .fillna({"app_order_share": 0.0})
    .withColumn(
        "churn",
        when(col("future_orders").isNull(), 1).otherwise(0)
    )
    .drop("future_orders", "category_order_count")
)

churn_features.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.online_shop_etl.churn_features"
)

display(churn_features)

# COMMAND ----------

from pyspark.sql.functions import col, count, avg

churn_features = spark.table(
    "workspace.online_shop_etl.churn_features"
)

# Check table schema
churn_features.printSchema()

# Check churn vs non-churn customers
display(
    churn_features.groupBy("churn")
    .agg(count("*").alias("customer_count"))
)

# Check feature statistics
display(
    churn_features.select(
        "total_spend",
        "number_of_orders",
        "average_order_value",
        "days_since_last_order",
        "app_order_share"
    ).summary()
)

# Get Delta table history
display(
    spark.sql("""
        DESCRIBE HISTORY workspace.online_shop_etl.churn_features
    """)
)

# COMMAND ----------

from pyspark.sql.functions import (
    countDistinct, count, min, max, col
)

fact = spark.table("workspace.online_shop_etl.fact_orders")

future_orders = fact.filter(
    (col("date_key") >= 20260801) &
    (col("date_key") <= 20261024)
)

print("Total future orders:", future_orders.count())

print(
    "Customers with future orders:",
    future_orders.select("customer_sk").distinct().count()
)

print(
    "Customers in feature table:",
    spark.table(
        "workspace.online_shop_etl.churn_features"
    ).count()
)

display(
    future_orders.groupBy("date_key")
    .agg(
        count("*").alias("orders"),
        countDistinct("customer_sk").alias("active_customers")
    )
    .orderBy("date_key")
)

# COMMAND ----------

from pyspark.sql.functions import col

dim = spark.table("workspace.online_shop_etl.dim_customer")

features = spark.table(
    "workspace.online_shop_etl.churn_features"
)

future = (
    fact.filter(
        (col("date_key") >= 20260801) &
        (col("date_key") <= 20261024)
    )
    .join(
        dim.select("customer_sk", "customer_id"),
        "customer_sk"
    )
    .select("customer_id")
    .distinct()
)

feature_ids = features.select("customer_id").distinct()

print("Future unique customer IDs:", future.count())

print(
    "Feature customers with future orders:",
    feature_ids.join(future, "customer_id", "inner").count()
)

print(
    "Feature customers without future orders:",
    feature_ids.join(future, "customer_id", "left_anti").count()
)

print(
    "Future customers without historical features:",
    future.join(feature_ids, "customer_id", "left_anti").count()
)

# COMMAND ----------

churned_customers = (
    spark.table("workspace.online_shop_etl.churn_features")
    .filter(col("churn") == 1)
)

display(churned_customers)

# COMMAND ----------

import mlflow
import mlflow.sklearn

mlflow.set_experiment("/Users/aansarana786@gmail.com/online-shop-churn")

print("MLflow version:", mlflow.__version__)
print("Experiment configured successfully.")

# COMMAND ----------


import pandas as pd
import mlflow
import mlflow.sklearn

from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.metrics import (
    accuracy_score,
    recall_score,
    precision_score,
    f1_score
)

# 1. Load data
df = spark.table(
    "workspace.online_shop_etl.churn_features"
).toPandas()

# 2. Features and target
X = df.drop(columns=["customer_id", "churn"])
y = df["churn"]

# 3. Split data
X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.30,
    random_state=42,
    stratify=y
)

# 4. Preprocessing
numeric_features = [
    "total_spend",
    "number_of_orders",
    "average_order_value",
    "days_since_last_order",
    "app_order_share"
]

preprocessor = ColumnTransformer([
    (
        "numeric",
        Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler())
        ]),
        numeric_features
    ),
    (
        "category",
        Pipeline([
            ("imputer", SimpleImputer(strategy="most_frequent")),
            ("encoder", OneHotEncoder(handle_unknown="ignore"))
        ]),
        ["favorite_category"]
    )
])

# 5. Decision Tree
pipeline = Pipeline([
    ("preprocessor", preprocessor),
    ("model", DecisionTreeClassifier(
        max_depth=3,
        class_weight="balanced",
        random_state=42
    ))
])

# 6. Train
pipeline.fit(X_train, y_train)

# 7. Predict
predictions = pipeline.predict(X_test)

# 8. Metrics
metrics = {
    "accuracy": float(accuracy_score(y_test, predictions)),
    "recall": float(recall_score(y_test, predictions, zero_division=0)),
    "precision": float(precision_score(y_test, predictions, zero_division=0)),
    "f1_score": float(f1_score(y_test, predictions, zero_division=0))
}

# 9. MLflow
mlflow.set_experiment(
    "/Users/aansarana786@gmail.com/online-shop-churn"
)

with mlflow.start_run(run_name="Decision_Tree_Clean"):

    mlflow.log_param("model", "Decision_Tree")
    mlflow.log_param("max_depth", 3)
    mlflow.log_param("class_weight", "balanced")
    mlflow.log_param("cutoff_date", "2026-08-01")
    mlflow.log_param("feature_table", "churn_features")
    mlflow.log_param("delta_table_version", 0)
    mlflow.log_param("test_size", 0.30)
    mlflow.log_param("random_state", 42)

    mlflow.log_metrics(metrics)

    mlflow.sklearn.log_model(
        sk_model=pipeline,
        artifact_path="churn_model"
    )

    decision_tree_run_id = mlflow.active_run().info.run_id

# 10. Basic output
print("Decision Tree completed successfully")
print("Run ID:", decision_tree_run_id)
print("Dataset rows:", len(df))
print("Training rows:", len(X_train))
print("Testing rows:", len(X_test))
print("Metrics:", metrics)


# COMMAND ----------


import pandas as pd
import mlflow
import mlflow.sklearn

from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.metrics import (
    accuracy_score,
    recall_score,
    precision_score,
    f1_score
)

# 1. Load Delta feature table
df = spark.table(
    "workspace.online_shop_etl.churn_features"
).toPandas()

# 2. Features and target
X = df.drop(columns=["customer_id", "churn"])
y = df["churn"]

# 3. Train-test split
X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.30,
    random_state=42,
    stratify=y
)

# 4. Preprocessing
numeric_features = [
    "total_spend",
    "number_of_orders",
    "average_order_value",
    "days_since_last_order",
    "app_order_share"
]

preprocessor = ColumnTransformer([
    (
        "numeric",
        Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler())
        ]),
        numeric_features
    ),
    (
        "category",
        Pipeline([
            ("imputer", SimpleImputer(strategy="most_frequent")),
            ("encoder", OneHotEncoder(handle_unknown="ignore"))
        ]),
        ["favorite_category"]
    )
])

# 5. Random Forest pipeline
pipeline = Pipeline([
    ("preprocessor", preprocessor),
    ("model", RandomForestClassifier(
        n_estimators=100,
        max_depth=5,
        class_weight="balanced",
        random_state=42
    ))
])

# 6. Train
pipeline.fit(X_train, y_train)

# 7. Predict
predictions = pipeline.predict(X_test)

# 8. Evaluation metrics
metrics = {
    "accuracy": float(accuracy_score(y_test, predictions)),
    "recall": float(recall_score(y_test, predictions, zero_division=0)),
    "precision": float(precision_score(y_test, predictions, zero_division=0)),
    "f1_score": float(f1_score(y_test, predictions, zero_division=0))
}

# 9. MLflow experiment
mlflow.set_experiment(
    "/Users/aansarana786@gmail.com/online-shop-churn"
)

# 10. Log model
with mlflow.start_run(run_name="Random_Forest_Clean"):

    mlflow.log_params({
        "model": "Random_Forest",
        "n_estimators": 100,
        "max_depth": 5,
        "class_weight": "balanced",
        "cutoff_date": "2026-08-01",
        "feature_table": "churn_features",
        "delta_table_version": 0,
        "test_size": 0.30,
        "random_state": 42
    })

    mlflow.log_metrics(metrics)

    mlflow.sklearn.log_model(
        sk_model=pipeline,
        name="churn_model"
    )

    random_forest_run_id = mlflow.active_run().info.run_id

# 11. Results
print("Random Forest completed successfully")
print("Run ID:", random_forest_run_id)
print("Training rows:", len(X_train))
print("Testing rows:", len(X_test))
print("Metrics:", metrics)


# COMMAND ----------

import pandas as pd
import mlflow
import mlflow.sklearn

from sklearn.model_selection import train_test_split
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, recall_score, precision_score, f1_score

# Load feature table
df = spark.table("workspace.online_shop_etl.churn_features").toPandas()

X = df.drop(columns=["customer_id", "churn"])
y = df["churn"]

# Same train/test split as other models
X_train, X_test, y_train, y_test = train_test_split(
    X, y,
    test_size=0.30,
    random_state=42,
    stratify=y
)

numeric_features = [
    "total_spend",
    "number_of_orders",
    "average_order_value",
    "days_since_last_order",
    "app_order_share"
]

categorical_features = ["favorite_category"]

# Same preprocessing
numeric_transformer = Pipeline([
    ("imputer", SimpleImputer(strategy="median")),
    ("scaler", StandardScaler())
])

categorical_transformer = Pipeline([
    ("imputer", SimpleImputer(strategy="most_frequent")),
    ("onehot", OneHotEncoder(handle_unknown="ignore"))
])

preprocessor = ColumnTransformer([
    ("num", numeric_transformer, numeric_features),
    ("cat", categorical_transformer, categorical_features)
])

# Logistic Regression pipeline
pipeline = Pipeline([
    ("preprocessor", preprocessor),
    ("model", LogisticRegression(
        max_iter=1000,
        class_weight="balanced",
        random_state=42
    ))
])

# Train and predict
pipeline.fit(X_train, y_train)
y_pred = pipeline.predict(X_test)

# Metrics
metrics = {
    "accuracy": float(accuracy_score(y_test, y_pred)),
    "recall": float(recall_score(y_test, y_pred, zero_division=0)),
    "precision": float(precision_score(y_test, y_pred, zero_division=0)),
    "f1_score": float(f1_score(y_test, y_pred, zero_division=0))
}

# MLflow experiment
mlflow.set_experiment("/Users/aansarana786@gmail.com/online-shop-churn")

with mlflow.start_run(run_name="Logistic_Regression_Clean"):

    mlflow.log_params({
        "model": "Logistic_Regression",
        "max_iter": 1000,
        "class_weight": "balanced",
        "cutoff_date": "2026-08-01",
        "feature_table": "churn_features",
        "delta_table_version": 0,
        "test_size": 0.30,
        "random_state": 42
    })

    mlflow.log_metrics(metrics)

    mlflow.sklearn.log_model(
        sk_model=pipeline,
        name="churn_model"
    )

    logistic_run_id = mlflow.active_run().info.run_id

print("Logistic Regression completed successfully")
print("Run ID:", logistic_run_id)
print("Dataset rows:", len(df))
print("Training rows:", len(X_train))
print("Testing rows:", len(X_test))
print("Metrics:", metrics)

# COMMAND ----------

# MAGIC %md
# MAGIC **Model Comparison and Selection**
# MAGIC
# MAGIC Three machine learning models—Logistic Regression, Decision Tree, and Random Forest—were trained and tracked using MLflow with the same feature table, cutoff date, and train-test split. Random Forest achieved the highest accuracy of 99.83%, followed by Decision Tree at 99.67% and Logistic Regression at 96.83%.
# MAGIC
# MAGIC However, all three models achieved zero recall, precision, and F1-score for the churn class. This is due to the extreme class imbalance, with only two churn customers among 2,000 records. Random Forest was selected based on accuracy for the next scoring demonstration, but its ability to identify churn customers remains unproven.

# COMMAND ----------

import mlflow
import mlflow.sklearn

run_id = "d0bd6f9361de4a839fb0e6eafa64b2ab"

model_uri = f"runs:/{run_id}/churn_model"

loaded_model = mlflow.sklearn.load_model(model_uri)

print("Random Forest model loaded successfully!")
print("Run ID:", run_id)

# COMMAND ----------

# Load 5 customers from the feature table
customers_df = spark.table(
    "workspace.online_shop_etl.churn_features"
).limit(5).toPandas()

# Keep customer IDs separately
customer_ids = customers_df["customer_id"]

# Prepare features (remove ID and target)
X_new = customers_df.drop(columns=["customer_id", "churn"])

# Generate predictions
predictions = loaded_model.predict(X_new)

# Generate churn probabilities
probabilities = loaded_model.predict_proba(X_new)[:, 1]

# Display results
results = pd.DataFrame({
    "customer_id": customer_ids,
    "actual_churn": customers_df["churn"],
    "predicted_churn": predictions,
    "churn_probability": probabilities
})

display(results)