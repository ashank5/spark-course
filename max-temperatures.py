# -*- coding: utf-8 -*-
"""
Created on Sun Sep 28 15:21:40 2025

@author: kumar
"""

from pyspark import SparkConf, SparkContext
conf = SparkConf().setMaster("local").setAppName("MaximumTemperature")
sc = SparkContext(conf = conf)

def parseLine(line):
    fields = line.split(",")
    stationId = fields[0]
    entryType = fields[2]
    temperature = float(fields[3]) * 0.1 * (9.0/5.0) + 32
    return (stationId, entryType, temperature)
    

lines = sc.textFile("file:///SparkCourse/1800.csv")
parsedlines = lines.map(parseLine)
maxTemps = parsedlines.filter(lambda x: 'TMAX' in x[1])
stationTemps = maxTemps.map(lambda x: (x[0], x[2]))
maxTemps = stationTemps.reduceByKey(lambda x, y: max(x,y) )
results = maxTemps.collect()

for result in results:
    print(result[0] + '\t{:.2f}F'.format(result[1]))
