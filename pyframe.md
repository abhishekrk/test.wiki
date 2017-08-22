# -*- coding: utf-8 -*-
"""
Created on Mon Aug 21 14:04:31 2017

@author: abhishek.kaushik01
"""

import os
import sys
from pyspark import SparkConf
from pyspark import SparkContext
from pyspark.sql import SQLContext
from pyspark.sql.types import *
from pyspark.sql import SparkSession
from pyspark.sql import Row

from pyspark.sql.functions import *

from imp import reload


reload(sys) #p3c
##sys.setdefaultencoding('utf8') #p3c
os.chdir("D:/pyfrm")
os.curdir


def read_csv(spark):
    df= spark.read.format("csv").option("header", "true").option("mode", "DROPMALFORMED").load("D:/pyfrm/data/contact_title.csv")
    return df;

    
def read_mysql(spark):
    df = spark.read.format("jdbc").option("url", "jdbc:mysql://localhost/test") \
        .option("driver", "com.mysql.jdbc.Driver") \
        .option("dbtable", "tbl_customer") \
        .option("user", "root") \
        .option("password", "").load()
    return df;
    
def read_postgre(spark):
    df = spark.read.format("jdbc").option("url", "jdbc:mysql://localhost/test") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "tbl_customer") \
        .option("user", "root") \
        .option("password", "").load()
    return df;
    
if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("TestFram") \
        .config("spark.sql.warehouse.dir", "D:/pyfrm") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .enableHiveSupport() \
        .getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel('WARN')
    sqlContext = SQLContext(spark)

    print("\n---------------Reading Contact list--------------\n")
    raw_data=read_mysql(spark)
    raw_data.show(20)