from pyspark import pipelines as dp 
from pyspark.sql.functions import *

## CREATING STREAMING VIEW ON TOP OF SILVER VIEW

@dp.temporary_view(
    name = "bookings_gold_view"
)

def bookings_gold_view ():
    df = spark.readStream.table("bookings_view")
    return df 


## CREATING FACT TABLE WITH AUTO_CDC

dp.create_streaming_table("fact_bookings")

dp.create_auto_cdc_flow(
    source = "bookings_gold_view",
    target = "fact_bookings",
    keys = ["booking_id"],
    sequence_by= "ModifiedDate",
    stored_as_scd_type=1
)






