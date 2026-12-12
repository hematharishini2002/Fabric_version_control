# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "b814227f-ef41-4cbe-a52a-bc0608cb3557",
# META       "default_lakehouse_name": "Lakehouse",
# META       "default_lakehouse_workspace_id": "6bb3b78a-f638-43a5-81d5-7ead529f5414",
# META       "known_lakehouses": [
# META         {
# META           "id": "b814227f-ef41-4cbe-a52a-bc0608cb3557"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "d989b9e5-8679-4608-a586-8800646cbeb8",
# META       "known_warehouses": [
# META         {
# META           "id": "d989b9e5-8679-4608-a586-8800646cbeb8",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

# Read customer CSV
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("abfss://Project_Sales@onelake.dfs.fabric.microsoft.com/Lakehouse.Lakehouse/Files/employee1_5rows.csv")
)

# df.write.format("delta") \
#     .mode("overwrite") \
#     .saveAsTable("Sales")

# Remove duplicate business keys
employee_df = df.dropDuplicates(["EmployeeID"])

# Generate surrogate key
w = Window.orderBy("EmployeeID")

dim_customer = (
    employee_df.withColumn(
        "EmployeeKey",
        row_number().over(w)
    )
    .select(
        "EmployeeKey",
        "EmployeeID",
        "EmployeeName",
        "Department"
    )
)

# Save to Lakehouse as Delta
dim_customer.write.format("delta") \
    .mode("append") \
    .saveAsTable("DimCustomer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# dim_salary = ( 
#     employee_df.select(
#         "Salary",
#         "EmployeeID",
#     )
# )
# # Save to Lakehouse as Delta
# dim_salary.write.format("delta") \
#     .mode("append") \
#     .saveAsTable("DimSalary")

employee_df.explain(True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# from pyspark.sql.functions import col

# # Read the dimension table
# dim_employee = spark.table("DimCustomer")

# # Prepare the employee salary data
# salary_df = (
#     employee_df
#     .select("EmployeeID", "Salary")
# )

# Join source data with dimension to get EmployeeKey , "EmployeeKey"
fact_employee = (
    dim_salary
    .join(
        dim_customer.select("EmployeeID"),
        on="EmployeeID",
        how="inner"
    )
    .select(
        "EmployeeID",
        "Salary"
    )
)

# Save as a Delta fact table in Lakehouse
fact_employee.write.format("delta") \
    .mode("append") \
    .saveAsTable("FactEmployee")

# # Verify
# display(spark.table("FactEmployee"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.show(2)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# teasting purpose this line added
