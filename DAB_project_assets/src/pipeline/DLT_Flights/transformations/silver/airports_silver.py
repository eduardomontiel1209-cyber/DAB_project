from pyspark  import pipelines as dp
from pyspark.sql.functions import *

@dp.temporary_view(
    name = "airports_silver_view"
)

def airports_silver_view():
    df_air = spark.readStream.table("airports_bronze")
    df_air = df_air.withColumn("ModifiedDate", current_timestamp())
    return df_air

dp.create_streaming_table("airports_silver")

dp.create_auto_cdc_flow(
    source = "airports_silver_view",
    target = "airports_silver",
    keys = ["airport_id"],
    sequence_by="ModifiedDate",
    stored_as_scd_type=1
)

