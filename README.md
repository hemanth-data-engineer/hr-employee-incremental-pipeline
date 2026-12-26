# HR Employee Incremental Pipeline

Company-style Databricks portfolio project using simulated HR employee data.

## Business problem
HR sends employee files with new joiners, department or salary updates, and employees leaving. The pipeline maintains one current record per employee and produces department, location, status, and salary-band reports.

## Architecture
Fake HR CSV files -> Auto Loader -> Bronze -> Lakeflow AUTO CDC SCD Type 1 Silver -> Gold reports -> validation -> scheduled Job.

## Tools
Databricks, PySpark, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, AUTO CDC, Databricks Jobs.

## Verified results
- Day 1 Bronze: 10,100 rows, 10,000 distinct employees
- Day 1 Silver: 9,977 current employees, invalid rows 0
- Day 2 incremental file: 100 UPDATE, 100 INSERT, 50 DELETE
- Final Bronze: 10,350 rows, 10,100 distinct employees
- Final Silver: 10,027 current employees, invalid rows 0
- Gold department/location/status/salary-band rows: 6/6/2/3
- Job succeeded in 1m 3s

## Privacy
Simulated data only. Email is masked in Silver and salary is also represented as a salary band for reporting.

## Automation
Daily 09:00 Asia/Calcutta schedule, landing-folder file-arrival trigger, retries, validation task, and failure notification.
