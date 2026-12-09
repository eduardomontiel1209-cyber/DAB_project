from pyspark import pipelines as dp 
from pyspark.sql.functions import *

## CREATING STREAMING VIEW ON TOP OF SILVER VIEW

@dp.temporary_view(
    name = "customers_gold_view"
)

def customers_gold_view ():
    df = spark.readStream.table("customers_view")
    return df 


## CREATING FACT TABLE WITH AUTO_CDC

dp.create_streaming_table("dim_customers")

dp.create_auto_cdc_flow(
    source = "customers_gold_view",
    target = "dim_customers",
    keys = ["passenger_id"],
    sequence_by= "ModifiedDate",
    stored_as_scd_type=2,
    except_column_list=["ModifiedDate"]
)






