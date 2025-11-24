# -*- coding: utf-8 -*-
"""
Created on Sun Oct  5 17:52:40 2025

@author: kumar
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import StructType, StructField, StringType, FloatType

spark = SparkSession.builder.appName("CustomerOrders").getOrCreate()

schema = StructType([StructField("customerId", StringType(), True),
                     StructField("amount_spent", FloatType(), True)])

df = spark.read.schema(schema).csv("file:///SparkCourse/customer-orders.csv")

# sum of amount and sort using withColumnRenamed and withColumn
customerOrders = df.groupBy("customerId").sum("amount_spent")\
    .withColumnRenamed("sum(amount_spent)", "total_spent")\
    .withColumn("total_spent", func.round(func.col("total_spent"), 2))

# sum of amount and sort using alias function
# customerOrders = df.groupBy("customerId").agg(
#     func.round(func.sum("amount_spent"), 2).alias("total_spent")
# )

#sum of amount and sort using withColumn  
# customerOrderAmountSorted = df.groupBy("customerId").sum("amount_spent")\
#     .withColumn("total_spent", func.col("sum(amount_spent)"))\
#     .select("customerId", "total_spent")\
#     .sort("total_spent")

#sort total_spent 
customerOrderAmountSorted = customerOrders.sort("total_spent")
customerOrderAmountSorted.show(customerOrderAmountSorted.count())