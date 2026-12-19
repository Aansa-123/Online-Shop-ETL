# Online Shop ETL and Churn Prediction

## Project Overview

This project implements an end-to-end ETL and data warehousing pipeline for an online shop using PostgreSQL, MongoDB, Google Colab, Databricks, Apache Spark, Delta Lake, and MLflow.

The pipeline extracts data from multiple sources, cleans and validates it, builds a dimensional warehouse, performs analytical transformations, and trains machine learning models to predict customer churn.

## Technologies Used

- **Data Sources:** PostgreSQL, MongoDB, Open-Meteo Weather API
- **ETL:** Python, Pandas, Google Colab
- **Data Engineering:** Databricks, PySpark, Spark SQL
- **Storage:** Delta Lake
- **Machine Learning:** Scikit-learn, MLflow
- **Version Control:** Git and GitHub

## Repository Structure

```text
Online-Shop-ETL/
├── README.md
├── notebooks/
│   ├── 01_Online_Shop_ETL_Colab.ipynb
│   └── 02_Online_Shop_ETL_Databricks.ipynb
├── screenshots/
│   ├── fact_orders_history.png
│   └── mlflow_comparison.png
└── diagrams/
    └── star_schema.png
```

## 1. Data Extraction and Transformation

Data was extracted from PostgreSQL, MongoDB, and the Open-Meteo Weather API.

| Dataset | Records |
|---|---:|
| Customers | 2,000 |
| Orders | 200,000 |
| MongoDB documents | 5,000 |
| Weather records | 1,986 |

The pipeline also extracted incremental orders. PostgreSQL was treated as the authoritative source for sales transactions so that supporting MongoDB records would not be counted as additional sales.

Data cleaning and validation produced:
- 200,000 clean orders
- 1,986 clean weather records
- 8 out of 8 data quality checks passed

## 2. Data Warehouse and Star Schema

The dimensional warehouse contains a central fact table connected to dimension tables.

| Table | Records |
|---|---:|
| fact_orders | 200,000 |
| dim_customer | 2,015 |
| dim_date | 730 |
| dim_category | 6 |

Customer history was handled using Slowly Changing Dimension Type 2. Fifteen detectable customer city changes were identified.

### Star Schema

![Star Schema](diagrams/star_schema.png)

## 3. Delta Lake and Incremental Processing

The warehouse tables were stored as Delta tables in Databricks.

An incremental MERGE processed 2,847 orders after the selected incremental date. The table remained at 200,000 rows because the incremental records matched existing records; no new records were inserted.

The Delta table history was inspected using `DESCRIBE HISTORY`.

Screenshot: `screenshots/fact_orders_history.png`

## 4. Gold Layer and Business Analysis

Three Gold-layer outputs were created using Spark SQL and the DataFrame API:

- `gold_monthly_sales`
- `gold_category_mix`
- `gold_customer_features`

### Key Findings

- Lahore had the highest revenue growth, approximately **3.88%**, comparing the selected 2026 period with the corresponding 2025 period.
- Electronics had the highest average order value at **78,435.23**.
- Rainy-day order activity did not show a consistent decrease across the three analyzed cities.

## 5. Customer Churn Prediction and MLflow

Customer churn features were created using a cutoff date of **2026-08-01**. A customer was labelled as churned if they placed no order during the period from 2026-08-01 to 2026-10-24.

The feature table contained 2,000 customers:
- 1,998 non-churn customers
- 2 churn customers

Three models were trained and tracked in MLflow.

| Model | Accuracy | Recall | Precision | F1 |
|---|---:|---:|---:|---:|
| Logistic Regression | 96.83% | 0 | 0 | 0 |
| Decision Tree | 99.67% | 0 | 0 | 0 |
| Random Forest | 99.83% | 0 | 0 | 0 |

Random Forest was selected for the scoring demonstration because it achieved the highest accuracy. However, the dataset was extremely imbalanced, and all models had zero recall for the churn class. Therefore, accuracy alone does not demonstrate effective churn detection.

The selected model was reloaded from MLflow using its run ID and used to score five customers. All five predictions were non-churn.

Screenshot: `screenshots/mlflow_comparison.png`

## 6. Conclusion

This project demonstrates a complete data engineering workflow, from multi-source extraction and data cleaning to dimensional modelling, incremental Delta processing, business analytics, and MLflow-based model tracking.

The results also highlight the importance of class balance and recall when evaluating models for business problems such as customer churn prediction.
