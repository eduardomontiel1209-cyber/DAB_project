from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dp.temporary_view(
    name = "customers_view"
)
    
def customers_view():
    df_cus = spark.readStream.table("customers_bronze")
    df_cus = df_cus.withColumn("ModifiedDate",current_timestamp())\
            .withColumn("name", upper(col("name")))
    return df_cus

dp.create_streaming_table("silver_customers")

dp.create_auto_cdc_flow(
    source = "customers_view",
    target = "silver_customers",
    keys = ["passenger_id"],
    sequence_by = "ModifiedDate",
    stored_as_scd_type = 1 
)


