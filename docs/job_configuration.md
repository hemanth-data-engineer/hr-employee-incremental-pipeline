# Job Configuration

Job: hr_employee_daily_job

Task 1: run_hr_employee_lakeflow
- Type: Pipeline
- Pipeline: hr_employee_lakeflow_pipeline
- Full refresh: off
- Retries: 5 minute delay, at most 2 retries

Task 2: validate_hr_employee
- Type: Notebook
- Notebook: hr_employee_validation
- Compute: Serverless
- Depends on Task 1, All succeeded
- Retries: 5 minute delay, at most 2 retries

Automation:
- Daily 09:00 Asia/Calcutta
- File-arrival trigger on /Volumes/workspace/hr_bronze/landing_files/
- Email notification on failure
