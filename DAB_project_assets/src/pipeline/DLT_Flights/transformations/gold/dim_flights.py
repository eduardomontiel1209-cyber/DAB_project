from pyspark import pipelines as dp 
from pyspark.sql.functions import *

## CREATING STREAMING VIEW ON TOP OF SILVER VIEW

@dp.temporary_view(
    name = "flights_gold_view"
)

def flights_gold_view ():
    df = spark.readStream.table("flights_view")
    return df 


## CREATING FACT TABLE WITH AUTO_CDC

dp.create_streaming_table("dim_flights")

dp.create_auto_cdc_flow(
    source = "flights_gold_view",
    target = "dim_flights",
    keys = ["flight_id"],
    sequence_by= "ModifiedDate",
    stored_as_scd_type=2,
    except_column_list=["ModifiedDate"]
)






