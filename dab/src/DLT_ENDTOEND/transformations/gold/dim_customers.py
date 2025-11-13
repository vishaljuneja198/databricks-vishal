import dlt
from pyspark.sql.functions import *

#we create view we also ised silver layer view for gold tables or scd 

#gold streaming view on top of silver view (nit silver table)

@dlt.view(
    name="customers_gold_view"
)

def stores_gold_view():
    df=spark.readStream.table("customers_silver_view")
    return df

#creating dim scd2 table with auto cdc

dlt.create_streaming_table(name = "dim_customers")

dlt.create_auto_cdc_flow(
    target="dim_customers",
    source="customers_gold_view",
    keys=["customer_id"],
    sequence_by=col('processDate'),
    stored_as_scd_type=2,
    except_column_list=['processDate']
)
