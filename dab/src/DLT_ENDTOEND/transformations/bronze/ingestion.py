import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *
#ingesting the sales data 
@dlt.table(
    name="sales_bronze"
)

def sales_bronze():
    df=spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format","csv")\
            .load("/Volumes/databricksansh/bronze/bronze_volume/sales/")
    return df


#ingesting the stores data 
@dlt.table(
    name="stores_bronze"
)

def stores_bronze():
    df=spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format","csv")\
            .load("/Volumes/databricksansh/bronze/bronze_volume/stores/")
    return df

#ingesting the products data 
@dlt.table(
    name="products_bronze"
)

def products_bronze():
    df=spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format","csv")\
            .load("/Volumes/databricksansh/bronze/bronze_volume/products/")
    return df

#ingesting the customers data 
@dlt.table(
    name="customers_bronze"
)

def customers_bronze():
    df=spark.readStream.format("cloudFiles")\
        .option("cloudFiles.format","csv")\
            .load("/Volumes/databricksansh/bronze/bronze_volume/customers/")
    return df







