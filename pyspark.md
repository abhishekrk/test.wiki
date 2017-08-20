"""
Created on Mon Aug 14 22:03:00 2017
@author: Abhishek R.Kaushik
"""

import os
import sys
import re
from pyspark import SparkConf
from pyspark import SparkContext
from pyspark.sql import SQLContext
from pyspark.sql.types import *
from pyspark.sql import SparkSession
from pyspark.sql import Row

from pyspark.sql.functions import *


reload(sys)
sys.setdefaultencoding('utf8')
os.chdir("F:/sb")
os.curdir


def read_csv(spark):
    df= spark.read.format("csv").option("header", "true").load("F:/sb/data/contact_title.csv")
    return df;

def write_csv(df,file_name):

    df.write.option("header", "true").mode('overwrite').csv("F:/sb/data/"+file_name)
    #return true;


def read_excel(sqlContext, location, sheet):
    df = sqlContext.read.format('com.crealytics.spark.excel').options(useHeader='true', inferSchema='true',location=location,sheetName=sheet,treatEmptyValuesAsNulls='true', addColorColumns='true').load()
    return df;

def func1(col1, col2):
    if col1 == None or col2 == None:
        return 3
    if col1 == col2:
        return 1
    return 0


if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("SeniorityMapping") \
        .config("spark.sql.warehouse.dir", "F:/sb") \
        .config("spark.executor.memory", "2g") \
        .config("spark.driver.memory", "2g") \
        .enableHiveSupport() \
        .getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel('WARN')
    sqlContext = SQLContext(spark)

    print("\n---------------Reading Contact list--------------\n")
    raw_data=read_csv(spark)
    raw_data.registerTempTable("raw_data1")
    step_one_df = spark.sql('select hs_id, trim(lower(current_title)) as current_title from raw_data1')
    #step_one_df.show()

    # Read Seniority Excel: SHEET - seniorityLevelDefinitions
    print("\n---------------Reading seniorityLevelDefinitions sheet --------------\n")
    sseniorit_raw_file ='F:/sb/data/seniorityMapping&seniorityLevelDefinitions_V8.xlsx'
    sseniorit_raw_file_sheet ="seniorityLevelDefinitions"
    senerioty_s1_df_raw =read_excel(sqlContext, sseniorit_raw_file, sseniorit_raw_file_sheet)
    senerioty_s1_df_raw.registerTempTable("seniorityLevelDefinitions")
    seniorityLevelDefinitions_one_df = sqlContext.sql('select _id as _id_left, abbreviation,definition,displayFlag, lastUpdatedDate,processingOrder,seniorityLevel,stopProcessingAfterMatch, buyersMatrixMapping,rank,abbreviation_color,definition_color,displayFlag_color, lastUpdatedDate_color,processingOrder_color,seniorityLevel_color,stopProcessingAfterMatch_color, version_color,buyersMatrixMapping_color,rank_color from seniorityLevelDefinitions limit 500 ')
    ##seniorityLevelDefinitions_one_df.show()


    # Read Seniority Excel: SHEET - seniorityMapping
    print("\n---------------Reading seniorityMapping sheet --------------\n")

    sseniorit_raw_file_sheet2 ="seniorityMapping"
    senerioty_s2_df_raw =read_excel(sqlContext, sseniorit_raw_file, sseniorit_raw_file_sheet2)
    senerioty_s2_df_raw.registerTempTable("seniorityMapping")
    seniorityMapping_two_df = sqlContext.sql('select *, length(jobTitleKeyword) as keywordLengthNew from seniorityMapping limit 500')
    #seniorityMapping_two_df.show()
    joined_df = seniorityLevelDefinitions_one_df.join(seniorityMapping_two_df, seniorityLevelDefinitions_one_df.seniorityLevel == seniorityMapping_two_df.seniority, "inner")
    ###write_csv(joined_df,"master_seniority.csv")  ### Uncomment this if want to save csv
    joined_df.registerTempTable("master_seniority_data")
    df_mstr_ref_data = sqlContext.sql("select *, jobTitleKeyword as originalKeyword, lower(jobTitleKeyword) as keyword from master_seniority_data order by keywordLengthNew desc")

    df_mstr_ref_data1= df_mstr_ref_data.withColumn("record_id", monotonically_increasing_id()+1)
    df_mstr_ref_data2=df_mstr_ref_data1.withColumn("seniorityId", substring(df_mstr_ref_data1._id,13,24))
    df_mstr_ref_data3=df_mstr_ref_data2.withColumn("lookupId", concat_ws('***',df_mstr_ref_data2.record_id.cast('string')))
    #write_csv(df_mstr_ref_data3,"master_seniority2.csv")   ### Uncomment this if want to save csv
    df_mstr_ref_data3.registerTempTable("reference_data_seniority")
    # if else
    df_null_keyword_or_IC_true = sqlContext.sql("select * from reference_data_seniority where length(keyword) =0 and seniority = 'Individual Contributor' ")
    df_null_keyword_or_IC_false = sqlContext.sql("select * from reference_data_seniority where length(keyword) !=0 and seniority != 'Individual Contributor' ")
    df_null_keyword_or_IC_false.registerTempTable("reference_data_seniority_IC_false")
    df_wholeFieldMatch_true = sqlContext.sql("select * from reference_data_seniority_IC_false where wholeFieldMatch=TRUE")
    df_wholeFieldMatch_false = sqlContext.sql("select * from reference_data_seniority_IC_false where wholeFieldMatch=FALSE")
    #df_wholeFieldMatch_true.show()

    df_contact_to_sm_left =df_wholeFieldMatch_true.join(step_one_df, step_one_df.current_title ==df_wholeFieldMatch_true.keyword,'left')
    df_contact_to_sm_inner =df_wholeFieldMatch_true.join(step_one_df, step_one_df.current_title ==df_wholeFieldMatch_true.keyword,'inner')

    # tokenize
    func1_udf = udf(func1, IntegerType())

    df_contact_to_sm_left_se = df_contact_to_sm_left.withColumn("matchedRecs1", func1_udf(df_contact_to_sm_left.current_title, step_one_df.current_title))
    #df_contact_to_sm_left_se.show()
    spark.stop()
