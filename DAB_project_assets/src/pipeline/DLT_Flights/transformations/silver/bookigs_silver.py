from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dp.temporary_view(
    name = "bookings_view"
)
    
def bookings_view():
    df_book = spark.readStream.table("bookings_bronze")
    df_book = df_book.withColumn("ModifiedDate",current_timestamp())\
            .withColumn("amount",col("amount").cast(DoubleType()))\
            .withColumn("booking_date",to_date(col("booking_date")))
    return df_book

dp.create_streaming_table("silver_bookings")

dp.create_auto_cdc_flow(
    source = "bookings_view",
    target = "silver_bookings",
    keys = ["booking_id"],
    sequence_by = "ModifiedDate",
    stored_as_scd_type = 1 
)


