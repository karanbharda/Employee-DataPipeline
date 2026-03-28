# Employee Data Pipeline (Spark + PostgreSQL + Docker)

##  Overview

This project implements an end-to-end data engineering pipeline that simulates real-world employee data processing.

The pipeline ingests raw CSV data containing multiple data quality issues, applies cleaning and transformation logic using Apache Spark, and loads the curated dataset into a PostgreSQL database.

All components are containerized using Docker to ensure reproducibility and environment consistency.

---

##  Architecture

```
Raw CSV (Dirty Data)
        ↓
Spark ETL Pipeline (Cleaning + Transformation + Enrichment)
        ↓
PostgreSQL (Structured Storage)
```

---

##  Tech Stack

* **Apache Spark (PySpark)** — Data processing and transformation
* **PostgreSQL** — Relational database for storing cleaned data
* **Docker & Docker Compose** — Containerized environment
* **Python (Pandas, NumPy, Faker)** — Data generation

---

##  Project Structure

```
employee-data-pipeline/
│
├── data/
│   ├── employees_raw.csv
│   └── employees_cleaned.csv/
│
├── scripts/
│   ├── generate_data.py
│   └── spark_job.py
│
├── sql/
│   └── schema.sql
│
├── jars/
│   └── postgresql-42.7.10.jar
│
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

##  Pipeline Workflow

### 1. Data Generation

* Generated 1000+ employee records
* Simulated real-world data issues:

  * Missing values
  * Duplicate employee IDs
  * Invalid email formats
  * Future hire dates
  * Salary formatting inconsistencies
  * Mixed casing in categorical fields

---

### 2. Data Cleaning (Spark)

Key data quality operations:

* Removed duplicate records using `employee_id`
* Validated emails using regex
* Filtered invalid and null critical fields
* Removed future hire dates
* Standardized text fields (names, department, status)
* Cleaned salary values (removed `$`, commas)

---

### 3. Transformations

* Created `full_name` column
* Extracted `email_domain`
* Calculated:

  * `age` (from birth_date)
  * `tenure_years` (from hire_date)
* Created `salary_band`:

  * Junior (<50k)
  * Mid (50k–80k)
  * Senior (>80k)

---

### 4. Data Quality Handling

* Invalid records filtered during transformation
* Zip codes sanitized and truncated to match database constraints
* Non-critical fields filled with default values

---

### 5. Data Loading (PostgreSQL)

* Loaded cleaned dataset into PostgreSQL using Spark JDBC
* Used Docker networking (`postgres` service name) for connectivity
* Enforced schema constraints for data integrity

---

##  Database Schema

Defined in `sql/schema.sql`:

* Primary key: `employee_id`
* Unique constraint: `email`
* Data types aligned with business requirements
* Default values for audit fields

---

##  Setup Instructions

### 1. Start Docker services

```bash
docker compose up -d
```

---

### 2. Enter Spark container

```bash
docker exec -it employee_spark bash
```

---

### 3. Install dependencies

```bash
pip install -r /home/jovyan/work/requirements.txt
```

---

### 4. Generate raw data

```bash
python generate_data.py
```

---

### 5. Run Spark pipeline

```bash
python spark_job.py
```

---

## Verify Output

### PostgreSQL access

```bash
docker exec -it employee_postgres psql -U admin -d employee_db
```

### Queries

```sql
SELECT COUNT(*) FROM employees_clean;

SELECT employee_id, full_name, email, department, salary_band
FROM employees_clean
LIMIT 10;
```

---

##  Challenges & Solutions

### 1. Missing JDBC Driver

* **Issue:** Spark failed to connect to PostgreSQL
* **Solution:** Added PostgreSQL driver using `spark.jars`

---

### 2. Schema Mismatch (Zip Code Length)

* **Issue:** Dirty data exceeded VARCHAR(10) limit
* **Solution:** Cleaned and truncated zip codes in Spark transformation layer

---

### 3. Dirty Real-World Data

* **Issue:** Inconsistent formats and invalid records
* **Solution:** Built robust validation and cleaning pipeline using Spark

---

##  Key Learnings

* Handling messy real-world datasets
* Designing Spark-based ETL pipelines
* Working with JDBC connectors
* Containerizing data workflows using Docker
* Debugging schema and data inconsistencies

---

## 🚀 Future Improvements

* Add orchestration using Apache Airflow
* Integrate data validation tools (e.g., Great Expectations)
* Scale to distributed Spark cluster
* Add automated testing for transformations

---

## 👨‍💻 Author
Karan Sunil Bharda