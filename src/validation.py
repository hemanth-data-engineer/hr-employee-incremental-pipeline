from pyspark.sql.functions import col,countDistinct,sum as spark_sum
bronze=spark.table("workspace.hr_bronze.employees_bronze_lakeflow")
silver=spark.table("workspace.hr_silver.employees_current_lakeflow")
bronze_rows=bronze.count()
silver_rows=silver.count()
invalid=silver.filter((col("employee_name")=="")|(col("department")=="")|(col("salary")<=0)).count()
print("Bronze rows:",bronze_rows)
print("Bronze distinct:",bronze.select(countDistinct("employee_id")).first()[0])
print("Silver rows:",silver_rows)
print("Silver distinct:",silver.select(countDistinct("employee_id")).first()[0])
print("Invalid Silver:",invalid)
print("Silver salary:",silver.select(spark_sum("salary")).first()[0])
for table in ["department_summary_lakeflow","location_summary_lakeflow","status_summary_lakeflow","salary_band_summary_lakeflow"]:
    df=spark.table("workspace.hr_gold."+table)
    employees=df.select(spark_sum("employee_count")).first()[0]
    print(table,": rows=",df.count(),"employees=",employees)
    assert employees==silver_rows
assert bronze_rows>=10350 and silver_rows>=10027 and invalid==0
print("HR validation passed successfully")
