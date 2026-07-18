# 🚀 End-to-End Data Engineering Pipeline using Databricks

## 📌 Project Overview

This project demonstrates an end-to-end Data Engineering pipeline built using **Databricks**, **PySpark**, **Delta Lake**, and the **Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline ingests raw FMCG data, transforms it into analytics-ready datasets, and orchestrates the complete workflow using **Databricks Workflows**.

---

## 🏗️ Architecture

```
                Raw CSV Files
                      │
                      ▼
              Bronze Layer (Raw)
                      │
          Data Cleaning & Validation
                      ▼
             Silver Layer (Processed)
                      │
      Business Transformations & Joins
                      ▼
            Gold Layer (Analytics)
                      │
                      ▼
          Databricks Workflows
```

---

## 🛠️ Tech Stack

- Databricks
- PySpark
- Delta Lake
- Databricks SQL
- Unity Catalog
- Databricks Workflows
- CSV Data Sources

---

## 📂 Project Structure

```
project/
│
├── 0_data/
│   ├── customers/
│   ├── products/
│   ├── pricing/
│   └── sales/
│
├── 1_codes/
│   ├── 1_setup/
│   │   ├── setup_catalog.ipynb
│   │   ├── utilities.ipynb
│   │   └── dim_date_table_creation.ipynb
│   │
│   ├── 2_dimension_data_processing/
│   │   ├── customers_data_processing.ipynb
│   │   ├── products_data_processing.ipynb
│   │   └── pricing_data_processing.ipynb
│   │
│   └── 3_fact_data_processing/
│       ├── full_load_fact.ipynb
│       └── incremental_load_fact.ipynb
│
└── README.md
```

---

## 🧱 Data Pipeline

### Bronze Layer
- Reads raw CSV files
- Stores raw data in Delta Tables
- Captures ingestion timestamp
- Stores file metadata

### Silver Layer
- Removes duplicates
- Handles null values
- Standardizes column names
- Applies data type conversions
- Performs data validation

### Gold Layer
- Builds analytical datasets
- Creates Fact and Dimension tables
- Optimized for reporting and analytics

---

## 📊 Data Model

### Dimension Tables
- Customer
- Product
- Pricing
- Date

### Fact Table
- Sales Fact

---

## 🔄 Incremental Processing

The project supports incremental loading using Delta Lake.

Features include:

- MERGE operations
- UPSERT logic
- Change Data Feed (CDF)
- Delta Transactions

---

## ⚙️ Workflow Orchestration

The notebooks are orchestrated using **Databricks Workflows**.

Execution order:

```
setup_catalog
        │
        ▼
dim_date_table_creation
        │
 ┌──────┼────────┐
 ▼      ▼        ▼
Customers Products Pricing
        │
        ▼
full_load_fact
        │
        ▼
incremental_load_fact
```

---

## 📈 Key Features

- End-to-End ETL Pipeline
- Medallion Architecture
- Delta Lake
- Incremental Loading
- Data Warehouse Design
- Databricks Workflows
- Unity Catalog
- PySpark Transformations

---

## 🎯 Skills Demonstrated

- PySpark
- SQL
- Delta Lake
- Data Warehousing
- ETL Pipeline Development
- Incremental Data Processing
- Databricks
- Data Modeling
- Workflow Orchestration

---

## 🚀 Future Improvements

- Integration with AWS S3
- Data Quality Validation
- Unit Tests
- CI/CD Pipeline
- Monitoring & Alerting
- Dashboard using Power BI

---

## 👩‍💻 Author

**Pujita Chakraborty**

Software Engineer | Data Engineer
