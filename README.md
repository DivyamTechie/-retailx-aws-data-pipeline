# RetailX - AWS Serverless Data Pipeline

End-to-end serverless data pipeline built on AWS to process retail sales data from raw CSV to analytics-ready Gold layer.

## Architecture

S3 (Raw) -> Lambda (Trigger) -> Glue (Cleaning) -> S3 (Clean) -> Glue (Gold) -> S3 (Gold) -> Athena -> QuickSight

Orchestrated by AWS Step Functions.

## Tech Stack
- AWS S3, Lambda, Glue, Step Functions, Athena, QuickSight
- Python, PySpark, SQL, JSON
- IAM, CloudWatch

## Pipeline Flow
1.  **Raw Layer:** CSV files uploaded to `s3://retailx-raw/` bucket.
2.  **Trigger:** S3 event triggers Lambda function `retailx-pipeline-trigger`.
3.  **Cleaning (Glue):** `retailx_data_cleaning.py` removes duplicates, handles nulls, standardizes columns. Output to Clean bucket.
4.  **Gold Layer (Glue):** `retailx_gold_warehouse.py` creates aggregated tables for analytics. Output to Gold bucket.
5.  **Orchestration:** Step Functions `retailx-pipeline-orchestrator` manages the full workflow with error handling and retries.
6.  **Analytics:** Athena queries on Gold data, visualized in QuickSight dashboard.

## Project Structure
lambda/ - Lambda trigger code
glue/ - Glue ETL jobs
step-functions/ - Workflow definition

## Key Features
- 100% Serverless - No servers to manage, pay per use
- Automated - File upload triggers full pipeline
- Scalable - Handles growing retail data
- Cost Effective - Uses Glue + Lambda on-demand

## Author
Divyam - Data Engineer
