import dlt
from pyspark.sql.functions import *

#we create view we also ised silver layer view for gold tables or scd 

#gold streaming view on top of silver view (nit silver table)

@dlt.view(
    name="sales_gold_view"
)

def sales_gold_view():
    df=spark.readStream.table("sales_silver_view")
    return df

#creating fact table with auto cdc

dlt.create_streaming_table(name = "facts_sales")

dlt.create_auto_cdc_flow(
    target="facts_sales",
    source="sales_gold_view",
    keys=["sales_id"],
    sequence_by=col('processDate'),
    stored_as_scd_type=1
)
