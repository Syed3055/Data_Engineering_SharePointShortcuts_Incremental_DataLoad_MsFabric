# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "79222635-00ee-4928-8bd6-996e87eaf2bc",
# META       "default_lakehouse_name": "ShareP_LH",
# META       "default_lakehouse_workspace_id": "bcbd8b10-5035-40d7-99fa-5adfdc46b912",
# META       "known_lakehouses": [
# META         {
# META           "id": "79222635-00ee-4928-8bd6-996e87eaf2bc"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.types import *


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cust_df = spark.sql("SELECT * FROM ShareP_LH.dbo.Customer_DF ")
display(cust_df)

pro_df = spark.sql("SELECT * FROM ShareP_LH.dbo.Product_DF ")
display(pro_df)

sales_df = spark.sql("SELECT * FROM ShareP_LH.dbo.Sales_DF ")
display(sales_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE TABLE if NOT EXISTS meta_mota(
    table_name varchar(45),
    lst_date timestamp
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
MERGE INTO meta_mota as t
using (select 'customer'as table_name ,'1900-01-01 00:00:00'as lst_date
union all select 'product','1900-01-01 00:00:00'
union all SELECT 'sales','1900-01-01 00:00:00')s
on t.table_name=s.table_name
when not MATCHED THEN
insert (table_name,lst_date)
values(s.table_name,s.lst_date)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

table_config = [
    {
        "table_name":"product",
        "df":pro_df,
        "path":"Tables/sil/pro_incc",
        "inc_col":"LastModifiedDate"
    },
    {
        "table_name":"customer",
        "df":cust_df,
        "path":"Tables/sil/cust_incc",
        "inc_col":"LastModifiedDate"
    },
    {
        "table_name":"sales",
        "df":sales_df,
        "path":"Tables/sil/sales_incc",
        "inc_col":"LastModifiedDate"
    }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table in table_config:
    table_name = table["table_name"]
    df = table["df"]
    path = table["path"]
    inc_col = table["inc_col"]
    lst_d = spark.sql(f"""
    select lst_date from meta_mota where table_name ='{table_name}'
    """)
    last_d = lst_d.collect()[0][0].strftime("%Y-%m-%d %H:%M:%S")
    incremental_df = df.filter(col(inc_col)>last_d)
    if incremental_df.rdd.isEmpty():
        print(f"Noo new rows found: {table_name}.....!")
        continue
    else:
        print(f"New Rows Found: {table_name}...Processing")
        if table_name=='product':
            incremental_df =incremental_df.withColumn("ProductName2", upper(col("ProductName")))
        elif table_name =='customer':
            incremental_df =incremental_df.withColumn('City2', upper(col("City")))
        elif table_name =='sales':
            incremental_df = incremental_df.withColumn('Category2' , upper(col('Category')))
    incremental_df.write.format('delta').option("mergeSchema", "true").mode('append').save(path)
    d_m = incremental_df.agg(max(inc_col))
    cdm = d_m.collect()[0][0].strftime("%Y-%m-%d %H:%M:%S")
    
    if cdm is not None:
        spark.sql(f"""
        UPDATE meta_mota
        set lst_date = '{cdm}'
        where table_name = '{table_name}'
        """)
    print(f" tablename: {table_name} :-Last modified date: {last_d}")
    print(f" tablename: {table_name} :-New modified date to: {cdm}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
