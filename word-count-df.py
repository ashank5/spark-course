# -*- coding: utf-8 -*-
"""
Created on Sun Oct  5 14:29:23 2025

@author: kumar
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as func

spark = SparkSession.builder.appName("WordCountDf").getOrCreate()

input_df = spark.read.text("file:///SparkCourse/book.txt")

words = input_df.select(func.explode(func.split(input_df.value, "\W+")).alias("word"))

words_without_empty_string = words.filter(words.word != "")

lowercase = words_without_empty_string.select(func.lower(words_without_empty_string.word).alias("word"))
wordCounts = lowercase.groupBy("word").count()

wordCountsSorted = wordCounts.sort("count")

wordCountsSorted.show(wordCountsSorted.count())