from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dp.temporary_view(
    name = "flights_view"
)
    
def flights_view():
    df_flight = spark.readStream.table("flights_bronze")
    df_flight = df_flight.withColumn("ModifiedDate",current_timestamp())\
            .withColumn("flight_date",to_date(col("flight_date"),"MM/dd/yyyy"))
    return df_flight

dp.create_streaming_table("silver_flights")

dp.create_auto_cdc_flow(
    source = "flights_view",
    target = "silver_flights",
    keys = ["flight_id"],
    sequence_by = "ModifiedDate",
    stored_as_scd_type = 1 
)


