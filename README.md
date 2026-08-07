# Sportswear Acquisition Data Integration Pipeline

## Project Overview

A large sports apparel company acquired a smaller sportswear brand that maintained years of sales, customer, and product data in inconsistent and unstructured formats. The lack of a standardized data platform made it difficult to integrate the acquired company's data into enterprise analytics and reporting.

This project demonstrates how a modern Data Engineering pipeline can solve that challenge using **Databricks**, **PySpark**, **Delta Lake**, and the **Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline ingests raw data from the acquired company's systems, stores it in the Bronze layer, cleanses and standardizes it in the Silver layer, and creates business-ready Gold datasets for reporting and analytics. The entire workflow is orchestrated using **Databricks Workflows**, providing an automated, scalable, and reliable data processing solution.

## Business Problem

- Sports apparel company acquires a smaller sportswear company.
- Historical data exists in multiple raw and inconsistent formats.
- Data quality issues prevent direct reporting and analysis.
- Business teams require a unified and trusted analytics layer.

## Solution

- Built an end-to-end Medallion Architecture pipeline.
- Ingested raw datasets into the Bronze layer.
- Cleaned, standardized, validated, and transformed data in the Silver layer.
- Generated analytics-ready Gold tables for business reporting.
- Orchestrated the complete pipeline using Databricks Workflows.

---

##  Architecture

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

## Tech Stack

- Databricks
- PySpark
- Delta Lake
- Databricks SQL
- Unity Catalog
- Databricks Workflows
- CSV Data Sources

---

##  Project Structure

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

##  Data Pipeline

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

##  Incremental Processing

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

## Key Features

- End-to-End ETL Pipeline
- Medallion Architecture
- Delta Lake
- Incremental Loading
- Data Warehouse Design
- Databricks Workflows
- Unity Catalog
- PySpark Transformations

---

##  Skills Demonstrated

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

##  Future Improvements

- Integration with AWS S3
- Data Quality Validation
- Unit Tests
- CI/CD Pipeline
- Monitoring & Alerting
- Dashboard using Power BI

---

##  Author

**Pujita Chakraborty**

Software Engineer | Data Engineer
