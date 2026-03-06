# Spark CDC Incremental Pipeline

## 📌 Overview

This project demonstrates a Change Data Capture (CDC) pipeline using PySpark and Delta Lake.

It simulates real-world incremental data ingestion handling:

- Inserts
- Updates
- Deletes
- Idempotent processing
- Delta Lake MERGE logic

---

## 🏗 Architecture

Source (CDC data) → Staging → Delta MERGE → Target Table

---

## 🔧 Key Concepts Implemented

- Delta Lake MERGE
- CDC handling (I/U/D)
- Incremental processing
- Schema enforcement
- Idempotent pipeline design
- Audit columns

---

## 🧠 Technologies Used

- PySpark
- Delta Lake
- Databricks
- SQL

---

## 🚀 How to Run

1. Execute the pipeline script.
2. Validate results using final row count checks.
3. Re-run to confirm idempotency.
