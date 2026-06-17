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
from pyspark.sql.functions import *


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

display(cust_df.select([count(when(col(c).isNull(),c)).alias(c) for c in cust_df.columns]))
display(pro_df.select([count(when(col(c).isNull(),c)).alias(c) for c in pro_df.columns]))
display(sales_df.select([count(when(col(c).isNull(),c)).alias(c) for c in sales_df.columns]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
CREATE table if not exists meta_dt(
    table_name varchar(45),
    up_date timestamp)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
MERGE into meta_dt as t
using( select 'product' as table_name, '1900-01-01 00:00:00' as up_date
union all select 'customer', '1900-01-01 00:00:00'
union all select 'sales','1900-01-01 00:00:00') s
on t.table_name=s.table_name
when not MATCHED then 
insert (table_name, up_date)
values(s.table_name, s.up_date)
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
        "df" : pro_df,
        "path":"Tables/sil/pro_inc",
        "inc_col":"LastModifiedDate"
    },

    {
        "table_name":"customer",
        "df":cust_df,
        "path":"Tables/sil/cust_inc",
        "inc_col":"LastModifiedDate"
    },

    {
        "table_name":"sales",
        "df":sales_df,
        "path":"Tables/sil/sales_inc",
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
    s_path = table["path"]
    inc_col = table["inc_col"]
    l_d = spark.sql(f"""
    select up_date from meta_dt where table_name ='{table_name}'
    """)
    c_ld = l_d.collect()[0][0].strftime("%Y-%m-%d %H:%M:%S")
    print(f"table name: {table_name}:: Last updatedDate = {c_ld}")
    incremental_df = df.filter(col(inc_col) > c_ld)
    if incremental_df.rdd.isEmpty():
        print(f"NOOO!..Record found : TableName: {table_name}:: ")
        continue
    else:
        print(f"New Records Found.{table_name}...Processing..!")
        if table_name =='product':
            incremental_df = incremental_df.withColumn("Product_name2", upper(col("ProductName")))
        elif table_name=='customer':
            incremental_df = incremental_df.withColumn("City2", upper(col("City")))
        elif table_name == 'sales':
            incremental_df = incremental_df.withColumn("Category2",upper(col("Category")))
    incremental_df.write.format('delta').mode('append').save(s_path)
    t_lm = incremental_df.agg(max(inc_col))
    c_t_lm = t_lm.collect()[0][0]

    print(f"Table_Last modify: {c_t_lm}")
    if c_t_lm is not None:
        spark.sql(f"""
        update meta_dt
        set up_date = TIMESTAMP'{c_t_lm}'
        where table_name = '{table_name}'
        """)

    
    


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

y = spark.sql("""
select up_date from meta_dt where table_name='product'
""")
display(y)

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
