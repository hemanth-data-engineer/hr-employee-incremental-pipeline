from pyspark import pipelines as dp
from pyspark.sql.functions import avg,col,count,current_timestamp,expr,lit,regexp_replace,round as spark_round,sum as spark_sum,trim,when,year
from pyspark.sql.types import DateType,IntegerType,LongType,StringType,StructField,StructType,TimestampType
landing_path="/Volumes/workspace/hr_bronze/landing_files/"
employee_schema=StructType([
 StructField("employee_id",IntegerType(),True),
 StructField("employee_name",StringType(),True),
 StructField("email",StringType(),True),
 StructField("department",StringType(),True),
 StructField("job_title",StringType(),True),
 StructField("location",StringType(),True),
 StructField("manager_id",IntegerType(),True),
 StructField("hire_date",DateType(),True),
 StructField("salary",LongType(),True),
 StructField("employment_status",StringType(),True),
 StructField("operation",StringType(),True),
 StructField("event_timestamp",TimestampType(),True)
])
@dp.table(name="workspace.hr_bronze.employees_bronze_lakeflow",comment="Raw HR employee incremental events")
def employees_bronze_lakeflow():
    return (spark.readStream.format("cloudFiles").option("cloudFiles.format","csv")
      .option("header","true").schema(employee_schema).load(landing_path)
      .withColumn("source_file",col("_metadata.file_path"))
      .withColumn("ingested_at",current_timestamp()))
@dp.temporary_view(name="employees_clean_stream")
def employees_clean_stream():
    return (spark.readStream.table("workspace.hr_bronze.employees_bronze_lakeflow")
      .filter(col("employee_id").isNotNull())
      .filter(col("employee_name").isNotNull()&(trim(col("employee_name"))!=""))
      .filter(col("department").isNotNull()&(trim(col("department"))!=""))
      .filter(col("salary")>0)
      .filter(col("operation").isin("INSERT","UPDATE","DELETE"))
      .withColumn("location",when(col("location").isNull()|(trim(col("location"))==""),lit("Unknown")).otherwise(trim(col("location"))))
      .withColumn("masked_email",regexp_replace(col("email"),"^[^@]+","***"))
      .withColumn("salary_band",when(col("salary")<700000,"Band A").when(col("salary")<1000000,"Band B").otherwise("Band C"))
      .withColumn("hire_year",year(col("hire_date")))
      .drop("email","source_file","ingested_at"))
dp.create_streaming_table(name="workspace.hr_silver.employees_current_lakeflow",comment="Current HR employees maintained by AUTO CDC SCD Type 1")
dp.create_auto_cdc_flow(target="workspace.hr_silver.employees_current_lakeflow",source="employees_clean_stream",keys=["employee_id"],sequence_by=col("event_timestamp"),apply_as_deletes=expr("operation = 'DELETE'"),except_column_list=["operation","event_timestamp"],stored_as_scd_type="1")
def current_employees():
    return spark.table("workspace.hr_silver.employees_current_lakeflow")
def employee_summary(group_column):
    return (current_employees().groupBy(group_column)
      .agg(count("employee_id").alias("employee_count"),spark_sum("salary").alias("total_salary"),spark_round(avg("salary"),2).alias("average_salary"))
      .orderBy(group_column))
@dp.materialized_view(name="workspace.hr_gold.department_summary_lakeflow")
def department_summary_lakeflow(): return employee_summary("department")
@dp.materialized_view(name="workspace.hr_gold.location_summary_lakeflow")
def location_summary_lakeflow(): return employee_summary("location")
@dp.materialized_view(name="workspace.hr_gold.status_summary_lakeflow")
def status_summary_lakeflow(): return employee_summary("employment_status")
@dp.materialized_view(name="workspace.hr_gold.salary_band_summary_lakeflow")
def salary_band_summary_lakeflow(): return employee_summary("salary_band")
