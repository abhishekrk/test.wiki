#############################################################################
#sparkR.session.stop()
#rm(list=ls())
sparkConnection <- function(vspark_path=(Sys.getenv("SPARK_HOME"))){
  # spark Connection
  # Set the system environment variables
  Status <- tryCatch(
    {
      
      Sys.setenv(SPARK_HOME=vspark_path)
      .libPaths(c(file.path(Sys.getenv("SPARK_HOME"), "R", "lib"), .libPaths()))
      library(SparkR, lib.loc = c(file.path(Sys.getenv("SPARK_HOME"), "R","lib")))
      vspark_session<-sparkR.session()

      return(vspark_session);	
      
    }
    , warning = function(w) return ("error occured in sparkConnection")
    , error = function(e) return ("error occured in sparkConnection")
    , finally = function(f) return ("success")
  ) 
  
}
#############################################################################

EnvSetup <- function(spark_path=(Sys.getenv("SPARK_HOME")),vsetupfilepath){
  # spark Connection
  # Set the system environment variables
  Status <- tryCatch(
    {
      env_sc <- sparkConnection(vspark_path=spark_path)
      df_setup <- read.json(vsetupfilepath)
      wd<-collect(selectExpr(df_setup,"Working_Dir")) 
      setwd(paste( wd," ",sep="") )
      return("success");	
      
    }
    , warning = function(w) return ("error occured in EnvSetup")
    , error = function(e) return (paste("error occured in EnvSetup",e))
    , finally = function(f) return ("success")
  ) 
  
}


#sparkR.session.stop()
setwd("D:\\DST_Repo\\trunk\\")
df_env <- EnvSetup(spark_path="D:\\spark-2.1.0\\",vsetupfilepath="D:\\DST_Repo\\trunk\\Config\\source_csv_config.json")
FilePathUpload <- paste0(getwd(),"/Framework/DFAI_Framework.R") 
source(FilePathUpload)
#showDF(df_env)

---------------------------------------------------------------------------------------------------------


Frame.r
----------------------------------

LOG_DIR <-"D:\\DST_Repo\\trunk\\logs"
logs<-function(etype,msg)
{
   now <- paste0("[",Sys.time(),"]")
   msg <-paste(now,etype,":",msg,"--\n")
   cat(file =paste0(LOG_DIR,"sparkr_logs.txt"),append = "TRUE",msg=msg)
 }
 
 
 errlog<-function(msg)
 {
   now <- paste0("[",Sys.time(),"]")
   msg <-paste(now,"Error:",msg,"--\n")
   cat(file =paste0(LOG_DIR,"error_logs.txt"),append = "TRUE",msg=msg)
 }
 
 
 
 warlog<-function(msg)
 {
   now <- paste0("[",Sys.time(),"]")
   msg <-paste(now,"warning:",msg,"--\n")
   cat(file =paste0(LOG_DIR,"warning_logs.txt"),append = "TRUE",msg=msg)
 }
#############################################################################

# function to read txt/csv/paraquet/json and convert to spark dataframe
fnReadFile<-function(vFilePath,vSource,vInferSchema="TRUE",vHeader='true')
{
  
  resultReadFile = tryCatch(
    {
      ########################################################
      
      df_read <- read.df(vFilePath, source=vSource,
                         inferSchema=vInferSchema,
                         header=vHeader)
      logs('INFO ', 'IN fnReadFile - SUCCESS')
      return(df_read)
      ########################################################
      
    }, 
    warning = function(w) { 
      Status <-paste("error occured in fnReadFile",w)  
      warlog(Status)
      }, 
    error = function(e)   { 
      Status <-paste("error occured in fnReadFile",e) 
      errlog(Status)
    }
    
  )
  return (resultReadFile);
}

#############################################################################

###Function to generate JDBC URL
fnGetJdbcURL <-function(vHost,vPort,vDBName,vSource){
  
  resultGetJdbcURL = tryCatch(
    {
      ########################################################
      
      vJdbcurl <- paste("jdbc:",vSource,"://",vHost,":",vPort,"/",vDBName,"","?ssl=false",  sep="")
      ########################################################
      msg<-paste0(vJdbcurl,"IN fnGetJdbcURL"," - SUCCESS ")
      logs('INFO ', msg)
      return(vJdbcurl)
    }, 
    warning = function(w) { Status <-paste("error occured in fnGetJdbcURL",w)
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnGetJdbcURL",e)  
    errlog(Status)
    }
    
  )
  return (resultGetJdbcURL);
  
}

#############################################################################

#### Function to prepare  JDBC URL   #########################
fnReadJDBC <-function(vHost,vPort,vDBName, vTableName, vUserName,vPassword, vSource)
  {  
  
    resultReadJDBC = tryCatch(
    {
      ########################################################
      
      vJdbcurl <-	fnGetJdbcURL(vHost,vPort,vDBName, vSource)
      sdf <- read.jdbc(vJdbcurl, vTableName, user = vUserName, password = vPassword )
      
      ########################################################
      msg<-paste0(vJdbcurl,"IN fnReadJDBC"," - SUCCESS ")
      logs('INFO ', msg)
      return(sdf)
    }, 
    warning = function(w) { Status <-paste("error occured in fnReadJDBC",w)  
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnReadJDBC",e) 
    errlog(Status)
    }
    
  )
  return (resultReadJDBC);
}


#############################################################################
###### Function to Write data through  JDBC

fnWriteJDBC <-function(vData,vHost,vPort,vDBName, vTableName, vUserName,vPassword, vSource,vMode)
  {  
  
  resultWriteJDBC = tryCatch(
    {
      ########################################################
      
      vJdbcurl <-	fnGetJdbcURL(vHost,vPort,vDBName, vSource)
      sdf <- write.jdbc(vData,vJdbcurl, vTableName, user = vUserName, 
                        password = vPassword ,mode =vMode  )
      
      ########################################################
      msg<-paste0(vJdbcurl,"IN fnWriteJDBC"," - SUCCESS ")
      logs('INFO ', msg)
      return(sdf)
    }, 
    warning = function(w) { Status <-paste("error occured in fnWriteJDBC",w)
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnWriteJDBC",e)  
    errlog(Status)
    }
    
  )
  return (resultWriteJDBC);
  
}

#############################################################################

# define  function to write txt/csv/paraquet/json 
fnWriteFile<-function(vDF,vFilePath,vSource="csv", vHeader="true",vMode="overwrite")
{
   result = tryCatch(
    {
      ########################################################
      
      resultWriteFile <- write.df(vDF, vFilePath, vSource, mode=vMode,header=vHeader) 
      
      ########################################################
      #Status <-"success"
      logs('INFO ', 'IN fnWriteFile - SUCCESS')
      return(resultWriteFile)
    }, 
    warning = function(w) { Status <-paste("error occured in fnWriteFile",w)   
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnWriteFile",e)
    errlog(Status)
    }
    
  )
  return (resultWriteFile);
}
###############################  function to read csv        ##############################################

fnReadCSV<-function(vFilePath)
{
  resultReadCSV = tryCatch(
    {
      ########################################################
      
      DF <- read.df( path=vFilePath, source="com.databricks.spark.csv",inferSchema="TRUE",header='true')
      
      ########################################################
      logs('INFO ', 'IN fnReadCSV - SUCCESS')
      return(DF)
    }, 
    warning = function(w) { Status <-paste("error occured in fnReadCSV",w)    
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnReadCSV",e)   
    errlog(Status)
    }
    
  )
  return (resultReadCSV);
}


##############################  function to read Excel     ###############################################
 
fnReadExcel<-function(vFilePath,vSource= "com.crealytics.spark.excel",vInferSchema="TRUE",vheader="true")
{
  resultReadExcel = tryCatch(
    {
      ########################################################
      
      DF <- read.df( location=vFilePath, source=vSource,inferSchema=vInferSchema,useHeader=vheader,
                     treatEmptyValuesAsNulls="true",inferSheetSchema=vInferSchema, addColorColumns="false")
      
      ########################################################
      logs('INFO ', 'IN fnReadExcel - SUCCESS')
      return(DF)
      
    }, 
    warning = function(w) { Status <-paste("error occured in fnReadExcel",w)    
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnReadExcel",e)  
    errlog(Status)
    }
    
  )
  return (resultReadExcel);
  
}


##########################################################
#   function to  add monotonically_increasing_id to dataframe
fnAddID<-function(dfAID,vStartWith)
{
  resultAddID = tryCatch(
    {
      print(vStartWith)
      ########################################################
      newDF <- withColumn(dfAID, "ID",monotonically_increasing_id() + vStartWith )
      ########################################################
      logs('INFO ', 'IN fnAddID - SUCCESS')
      return(newDF)
    }, 
    warning = function(w) { Status <-paste("error occured in fnAddID",w)  
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnAddID",e)  
    errlog(Status)
    }
   )
  return (resultAddID);
  
}

##########################################################
#   function to   write source mismatch schema files
fnWriteSourceMismatch<-function(dfSourceData,vCompareSchemaPath,vMapSchemaPath,dfStructSchema)
{
  resultWriteSchemaFile = tryCatch(
    {
      dfColNamesFile <- fnReadSchemaDF(dfSourceData,"File")
      vCSDFTmp <- join(dfColNamesFile, dfStructSchema, dfColNamesFile$File_ColumnName == dfStructSchema$Source_ColumnName, "fullouter")
      
      vCSResultDF <- selectExpr(vCSDFTmp,
                                "(case when File_ColumnName is null then '[Not Found]' else File_ColumnName end) as File_ColumnName",
                                "(case when File_DataType is null then '[--]' else File_DataType end) as File_DataType",
                                "(case when Source_ColumnName is null then '[Not Found]' else Source_ColumnName end) as Source_ColumnName",
                                "(case when Source_DataType is null then '[--]' else Source_DataType end) as Source_DataType",
                                "(case when File_ColumnName is null then 'Missing' when Source_ColumnName is null then 'New' else 'Match' end) as Result")
      ########################################################
      dfWSFMapFile <- selectExpr(vCSResultDF,"File_ColumnName","Source_ColumnName","Result")
      write.csv(as.data.frame(vCSResultDF), file = vCompareSchemaPath,na="" ,row.names = FALSE)
      write.csv(as.data.frame(dfWSFMapFile), file = vMapSchemaPath,na="",row.names = FALSE)
      Status <-"success"
      logs('INFO ', 'IN fnWriteSourceMismatch - SUCCESS')
      return(Status)
    }, 
    warning = function(w) {   Status <-"error occured in fnWriteSchemaFile" 
    warlog(Status)
    }, 
    error = function(e)   {   Status <-"error occured in fnWriteSchemaFile" 
    errlog(Status)
    }
    
  )
    return (resultWriteSchemaFile);
}


##########################################################
#   function to   write stage  mismatch schema files
fnWriteStageMismatch<-function(dfStageData,vCompareSchemaPath,vMapSchemaPath,dfStructSchema)
{
  resultWriteSchemaFile = tryCatch(
    {
      dfColNamesDB <- fnReadSchemaDF(dfStageData,"DB")
      vCSDFTmp <- join(dfColNamesDB, dfStructSchema, dfColNamesDB$DB_ColumnName == dfStructSchema$Stage_ColumnName, "leftouter")
      
      vCSResultDF <- selectExpr(vCSDFTmp,
                                "DB_ColumnName",
                                "DB_DataType",
                                "(case when Stage_ColumnName is null then '[Not Found]' else Stage_ColumnName end) as Stage_ColumnName",
                                "(case when Stage_DataType is null then '[--]' else Stage_DataType end) as Stage_DataType",
                                "(case when Stage_ColumnName is null then 'Missing'  else 'Match' end) as Result")
      ########################################################
      dfWSFMapFile <- selectExpr(vCSResultDF,"DB_ColumnName","Stage_ColumnName","Result")
      write.csv(as.data.frame(vCSResultDF), file = vCompareSchemaPath,na="" ,row.names = FALSE)
      write.csv(as.data.frame(dfWSFMapFile), file = vMapSchemaPath,na="",row.names = FALSE)
      Status <-"success"
      logs('INFO ', 'IN fnWriteStageMismatch - SUCCESS')
      return(Status)
    }, 
    warning = function(w) {   Status <-"error occured in fnWriteSchemaFile"   
    warlog(Status)
    }, 
    error = function(e)   {   Status <-"error occured in fnWriteSchemaFile" 
    errlog(Status)
    }
    
  )
  return (resultWriteSchemaFile);
}

##########################################################
#   function to   write map schema file
fnWriteSchemaFile<-function(dfCompareSchema,vCompareSchemaPath,vMapSchemaPath)
{
  resultWriteSchemaFile = tryCatch(
    {
      dfWSFMapFile <- selectExpr(dfCompareSchema,"Source_ColumnName","Stage_ColumnName","Result")
      write.csv(as.data.frame(dfCompareSchema), file = vCompareSchemaPath,na="",row.names = FALSE )
      write.csv(as.data.frame(dfWSFMapFile), file = vMapSchemaPath,na="",row.names = FALSE)
      Status <-"success"
      logs('INFO ', 'IN fnWriteSchemaFile - SUCCESS')
      return(Status)
    }, 
    warning = function(w) {   Status <-"error occured in fnWriteSchemaFile" 
    warlog(Status)
    }, 
    error = function(e)   {   Status <-"error occured in fnWriteSchemaFile"
    errlog(Status)
    }
    
  )
  return (resultWriteSchemaFile);
}

######################################## Function to Read schema of base data frame #############
fnReadSchemaDF<-function(dfSchema,vHeader)
{
  resultReadSchemaDF = tryCatch(
    {
      vRSColname<-paste0(vHeader,"_ColumnName")
      vRSDatatype<-paste0(vHeader,"_DataType")
      vRSStructSchema <-  structType(structField(vRSColname, "string"), structField(vRSDatatype, "string"))
      vSRSchemaDB <- dtypes(dfSchema)
      Cnames_db_Map <- as.DataFrame(vSRSchemaDB,vRSStructSchema)
      logs('INFO ', 'IN fnReadSchemaDF - SUCCESS')
      return(Cnames_db_Map)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnReadSchemaDF",w)  
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnReadSchemaDF",e)
    errlog(Status)
    }
    
  )
  return (resultReadSchemaDF);
  
}

######################################## Function to check table exists #############

fnCheckTableExists<-function(vSourceConfigPrm)
{
  resultCheckTableExists = tryCatch(
    {
      vCTEStgTablename <- vSourceConfigPrm$StgTablename
      vCTEDBHost <- vSourceConfigPrm$StgDBHost
      vCTEDBport <- vSourceConfigPrm$StgDBport
      vCTEDBName <- vSourceConfigPrm$StgDBName
      vCTEDBusername <- vSourceConfigPrm$StgDBusername
      vCTEDBpassword <- vSourceConfigPrm$StgDBpassword
      vCTEDBsource <- vSourceConfigPrm$StgDBsource
      vCTEStgDBDictionary <- vSourceConfigPrm$StgDBDictionary
      vCTEStgDBDictionarySchema <- vSourceConfigPrm$StgDBDictionarySchema
      vCTEStgDBDictionaryCol <- vSourceConfigPrm$StgDBDictionaryCol
      
      dfCTEDictionary <- fnReadJDBC(vHost=vCTEDBHost ,vPort=vCTEDBport,
                                    vDBName=vCTEStgDBDictionarySchema, 
                                    vTableName=vCTEStgDBDictionary, 
                                    vUserName=vCTEDBusername, 
                                    vPassword=vCTEDBpassword, vSource=vCTEDBsource)
      vClassDictionary<-class(dfCTEDictionary)
      if(identical(vClassDictionary,"SparkDataFrame"))
      {
        vCTEDictionaryFilter <- paste(vCTEStgDBDictionaryCol," like '",vCTEStgTablename,"'",sep="") 
        dfCTEStgtablelist <- filter(dfCTEDictionary,vCTEDictionaryFilter)
        if(count(dfCTEStgtablelist)>0){ chk_status <- 'yes'} else {chk_status <- 'no'}
      }else{
        chk_status <- dfCTEDictionary 
      }
      logs('INFO ', 'IN fnCheckTableExists - SUCCESS')
      return(chk_status)
    }, 
    warning = function(w) {   Status <-paste("error occured in CheckTableExists",w)   
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in CheckTableExists",e) 
    errlog(Status)
    }
    
  )
  return (resultCheckTableExists);
}


######################################## Function to Read Stage data  #############
fnReadStage<-function(vStgConfigPrm)
{
  resultReadStage = tryCatch(
    {
      vRSStgTablename <- vStgConfigPrm$StgTablename
      vRSHost <- vStgConfigPrm$StgDBHost
      vRSport <- vStgConfigPrm$StgDBport
      vRSName <- vStgConfigPrm$StgDBName
      vRSusername <- vStgConfigPrm$StgDBusername
      vRSpassword <- vStgConfigPrm$StgDBpassword
      vRSsource <- vStgConfigPrm$StgDBsource
      
      dfRSStageData <- fnReadJDBC(vHost=vRSHost,vPort=vRSport,vDBName=vRSName,
                                  vTableName=vRSStgTablename, vUserName=vRSusername, 
                                  vPassword=vRSpassword, vSource=vRSsource)
      logs('INFO ', 'IN fnReadStage - SUCCESS')
      return(dfRSStageData)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnReadStage",w)  
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnReadStage",e) 
    errlog(Status)
    }
    
  )
  return (resultReadStage);
}


######################################## Function to Write Stage data  #############

fnWriteStageBackup<-function(dfWSBData,vStgConfigPrm,vWSBMode)
{
  resultWriteStageBackup = tryCatch(
    {
      
      vWSBStgTablename <- vStgConfigPrm$StgTablename
      vWSBHost <- vStgConfigPrm$StgDBHost
      vWSBport <- vStgConfigPrm$StgDBport
      vWSBName <- vStgConfigPrm$StgDBName
      vWSBusername <- vStgConfigPrm$StgDBusername
      vWSBpassword <- vStgConfigPrm$StgDBpassword
      vWSBsource <- vStgConfigPrm$StgDBsource
      vWSBStgTableBkname <- paste0(vWSBStgTablename,"_bk")
      dfWSBStageData <- fnWriteJDBC(vData=dfWSBData,vHost=vWSBHost,vPort=vWSBport,vDBName=vWSBName,
                                   vTableName=vWSBStgTableBkname, vUserName=vWSBusername, 
                                   vPassword=vWSBpassword, 
                                   vSource=vWSBsource,vMode=vWSBMode)
      if(is.null(dfWSBStageData))
      {
        dfWSBStageData<-"Write Stage Backup Success"
      }
      logs('INFO ', 'IN fnWriteStageBackup - SUCCESS')
      return(dfWSBStageData)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnWriteStageBackup",w) 
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnWriteStageBackup",e)  
    errlog(Status)
    }
    
  )
  return (resultWriteStageBackup);
}
############# function to write stage table #######################

fnWriteStage<-function(dfData,vStgConfigPrm,vWSMode)
{
  resultWriteStage = tryCatch(
    {
      
      vWSStgTablename <- vStgConfigPrm$StgTablename
      vWSHost <- vStgConfigPrm$StgDBHost
      vWSport <- vStgConfigPrm$StgDBport
      vWSName <- vStgConfigPrm$StgDBName
      vWSusername <- vStgConfigPrm$StgDBusername
      vWSpassword <- vStgConfigPrm$StgDBpassword
      vWSsource <- vStgConfigPrm$StgDBsource
      
      dfWSStageData <- fnWriteJDBC(vData=dfData,vHost=vWSHost,vPort=vWSport,vDBName=vWSName,
                                   vTableName=vWSStgTablename, vUserName=vWSusername, 
                                   vPassword=vWSpassword, 
                                   vSource=vWSsource,vMode=vWSMode)
      print(dfWSStageData)
      if(is.null(dfWSStageData))
      {
        msg<-paste0("write success for table ",vWSStgTablename)
        logs(msg,"In WriteStage")
        dfWSStageData<-"Success"
      }
      
      logs('INFO ', 'IN fnWriteStage - SUCCESS')
      return(dfWSStageData)
    }, 
    warning = function(w) { 
      Status <-paste("error occured in fnWriteStage",w)   
      warlog(Status)
    }, 
    error = function(e)   {   
      Status <-paste("error occured in fnWriteStage",e) 
      errlog(Status) 
    }
    
  )
  return (resultWriteStage);
}




####################### function to assign schema for source to stage ##################


fnCastSourceToStage<-function(dfCastSchema,dfSource)
{
  resultCastSourceToStage = tryCatch(
    {
      dfCastSchema <- selectExpr(dfCastSchema,"Source_ColumnName","Stage_ColumnName","Source_DataType")
      createOrReplaceTempView(dfSource, "sourcetable")
      vPMCollected <- collect(dfCastSchema)
      
      vSrcColumn <-vPMCollected[1,1]
      vStgColumn <-vPMCollected[1,2]
      vType<-vPMCollected[1,3]
      vPMFinalStr <- as.character( paste0("select cast( ",vSrcColumn," as ",vType," ) as ",vStgColumn ) )
      
      for (i in 2 : nrow(vPMCollected))
      {
        
        vSrcColumn <-vPMCollected[i,1]
        vStgColumn <-vPMCollected[i,2]
        vType<-vPMCollected[i,3]
        if(identical(vType,"date")){
          vPMTmpstr <- as.character( paste0(",TO_DATE(CAST(UNIX_TIMESTAMP(",vSrcColumn,",'MM/dd/yyyy') AS TIMESTAMP)) as ",vStgColumn )) 
        }else{ 
          vPMTmpstr <- as.character( paste0(",cast(",vSrcColumn," as ",vType," ) as ",vStgColumn )) 
        }
        vPMFinalStr <- as.character(paste0(vPMFinalStr,vPMTmpstr))
      }
      vPMFinalStr <- paste0(vPMFinalStr," from  ","sourcetable") 
      dfPMDataMapped <- sql(vPMFinalStr)
      logs('INFO ', 'IN fnCastSourceToStage - SUCCESS')
      return(dfPMDataMapped)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnCastSourceToStage",w)  
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnCastSourceToStage",e) 
    errlog(Status) 
    }
    
  )
  return (resultCastSourceToStage);
}



##########################################################
#   function to   compare source file and struct files
fnCompareStruct<-function(dfWCSSourceDataSchema,vWCSCompareSchemaPath,vWCSMapSchemaPath,dfWCSStructSchema)
{
  resultCompareStruct = tryCatch(
    {
      vWCSDFTmp <- join(dfWCSSourceDataSchema, dfWCSStructSchema, 
                        dfWCSSourceDataSchema$File_ColumnName == dfWCSStructSchema$Source_ColumnName, 
                        "fullouter")
      
      dfWCSResult <- selectExpr(vWCSDFTmp,
                                "(case when File_ColumnName is null then '[Not Found]' else File_ColumnName end) as File_ColumnName",
                                "(case when File_DataType is null then '[--]' else File_DataType end) as File_DataType",
                                "(case when Source_ColumnName is null then '[Not Found]' else Source_ColumnName end) as Source_ColumnName",
                                "(case when Source_DataType is null then '[--]' else Source_DataType end) as Source_DataType",
                                "(case when Stage_ColumnName is null then '[--]' else Stage_ColumnName end) as Stage_ColumnName",
                                "(case when File_ColumnName is null then 'Missing' when Source_ColumnName is null then 'New' else 'Match' end) as Result")
      ########################################################
      #dfWSFMap <- selectExpr(dfWCSResult,"File_ColumnName","Source_ColumnName","Result")
      dfWCSResultFilter <- filter(dfWCSResult, "result !='Match'")
      dfWSFMap <- selectExpr(dfWCSResult,"File_ColumnName","Source_ColumnName","Stage_ColumnName","Result")
      
      if(count(dfWCSResultFilter)>0)
      {
       
        vRsltWriteCompareSchema<-  fnWriteCSV(dfWCSResult,vWCSCompareSchemaPath)
        vRsltWriteMapSchema<-  fnWriteCSV(dfWSFMap,vWCSMapSchemaPath)
        Status <-"FALSE"
      }else{
        Status <-"TRUE"
      }
      logs('INFO ', 'IN fnCompareStruct - SUCCESS')
      return(Status)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnCompareStruct",w) 
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnCompareStruct",e) 
    errlog(Status) 
    }
    
  )
  return (resultCompareStruct);
}



############### function to write CSV - log missing########################
fnWriteCSV<-function(dfWrite,vWriteCSVPath)
{
  
  resultWriteCSV = tryCatch(
    {
      write.csv(as.data.frame(dfWrite), file = vWriteCSVPath, na="" ,row.names = FALSE)
    }, 
    warning = function(w) { Status <-paste("error occured in fnWriteCSV",w) 
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnWriteCSV",e)  
    errlog(Status) 
    }
    
  )
  return (resultWriteCSV);
}

############### function to read config json ########################
fnReadConfigJson<-function(vConfigJsonPath)
{
  
  resultConfigJson = tryCatch(
    {
      ########################################################
      
      
      #vFilePathUpload <- paste0(getwd(),vConfigJsonPath) 
      vSqueryStageConfig <- paste0("select stage_config.* from json.`",vConfigJsonPath,"`")
      dfStageConfig <- sql(vSqueryStageConfig)
      vRDFJSONStageConfig<-collect(dfStageConfig,"stage_config")
      ########################################################
      logs('INFO ', 'IN fnReadConfigJson - SUCCESS')
      return(vRDFJSONStageConfig)
    }, 
    warning = function(w) { Status <-paste("error occured in fnReadConfigJson",w) 
    warlog(Status)
    }, 
    error = function(e)   { Status <-paste("error occured in fnReadConfigJson",e)  
    errlog(Status) 
    }
    
  )
  return (resultConfigJson);
}


fnCompareStage<-function(dfWCSStageDataSchema,vWCSCompareSchemaPath,vWCSMapSchemaPath,dfWCSStructSchema)
{
  resultCompareStage = tryCatch(
    {
      vWCSDFTmp <- join(dfWCSStageDataSchema, dfWCSStructSchema, 
                        dfWCSStageDataSchema$DB_ColumnName == dfWCSStructSchema$Stage_ColumnName, 
                        "leftouter")
      
      dfWCSResult <- selectExpr(vWCSDFTmp,
                                " DB_ColumnName", " DB_DataType",
                                " Source_ColumnName"," Source_DataType",
                                " Stage_ColumnName",
                                "(case when Stage_ColumnName is null then 'Not Found' else '--' end) as Result")
      ########################################################
      
      dfWCSResultFilter <- filter(dfWCSResult, " result == 'Not Found'")
      dfWSFMap <- selectExpr(dfWCSResult,"DB_ColumnName","DB_DataType","Stage_ColumnName","Result")
      
      if(count(dfWCSResultFilter)>0)
      {
        vRsltWriteCompareSchema<-  fnWriteCSV(dfWCSResult,vWCSCompareSchemaPath)
        vRsltWriteMapSchema<-  fnWriteCSV(dfWSFMap,vWCSMapSchemaPath)
        Status <-"FALSE"
      }else{
        Status <-"TRUE"
      }
      logs('INFO ', 'IN fnCompareStage - SUCCESS')
      return(Status)
    }, 
    warning = function(w) {   Status <-paste("error occured in fnCompareStage",w)
    warlog(Status)
    }, 
    error = function(e)   {   Status <-paste("error occured in fnCompareStage",e)
    errlog(Status)
    }
    
  )
  return (resultCompareStage);
}

----------------------------------------------------------

writeStuc

vFilePathUpload <- paste(getwd(),"/Config/source_csv_config.json",sep="") 
vSqueryStageConfig <- paste0("select stage_config.* from json.`",vFilePathUpload,"`")
dfStageConfig <- sql(vSqueryStageConfig)
vRDFJSONStageConfig<-collect(dfStageConfig,"stage_config")


vErrorMsg<-"NULL"
vNumSources <- ncol(vRDFJSONStageConfig)

for (i in 1 : vNumSources)
{
  vSquerySource <- paste0("select stage_config.Source",i,".* from json.`",vFilePathUpload,"`") 
  dfJSONSource <- sql(vSquerySource)
  vCollectSource <- paste0("Source",i) 
  vSourceConfigPrm<-collect(dfJSONSource,vCollectSource)
  vLDCSVPath <- vSourceConfigPrm$CSVPath
  vLDFilePath <- paste(getwd(),vLDCSVPath,sep="") 
  print(vLDFilePath)
  
  dfSourceData <-fnReadFile(vFilePath=vLDFilePath,vSource= "com.databricks.spark.csv",vInferSchema="true",vHeader="true")

  if(class(dfSourceData)=="SparkDataFrame")
  {
   
    vCnamesSourceData <- fnReadSchemaDF(dfSourceData,"Source")
    vLDStgTablename <- vSourceConfigPrm$StgTablename
    print(vLDStgTablename)
    vTmpIDRDD<- data.frame("colname"="ID","coltype"="bigint")
    dfAddIDColumn <- createDataFrame(vTmpIDRDD)
    vCnamesSourceData <- union(vCnamesSourceData,dfAddIDColumn)
    vCnamesSourceSchema <- selectExpr(vCnamesSourceData,"Source_ColumnName","Source_ColumnName as Stage_ColumnName","'Match' as Result","Source_DataType")
    vLDSourceStructPath <- paste0(getwd(),"/Schema/","Source_",vLDStgTablename,"_Struct.csv") 
    write.csv(as.data.frame(vCnamesSourceSchema), file = vLDSourceStructPath,na="",row.names = FALSE)
  }else{
    vProceedStatus<-"false"
    vErrorMsg<-paste(vErrorMsg,"Error with File",vLDFilePath,dfSourceData)
  }
  
  #dfSourceData <-fnReadFile(vFilePath=vLDFilePath,vSource= "com.databricks.spark.csv",vInferSchema="false",vHeader="true")
  #dfSourceData<- fnAddID(dfSourceData,1)
  #showDF(dfSourceData)
  #vSourceStructPath <- paste0(getwd(),"/Code/Schema/","Source_",vLDStgTablename,"_Struct.csv") 
  #dfSourceCastSchema <-fnReadFile(vFilePath=vSourceStructPath,vSource= "com.databricks.spark.csv",vInferSchema="true",vHeader="true")
  #print(dfSourceCastSchema)
  #dfSourceData <- fnCastSchema(dfSourceCastSchema,dfSourceData)
  #print(dfSourceData)
  #showDF(dfSourceData)
  
  
 }

vErrorMsg


-------------------
load stage


vLSFilePathUpload <- "./Config/source_csv_config.json" 
vLSSqueryStageConfig <- paste0("select stage_config.* from json.`",vLSFilePathUpload,"`")
print(vLSSqueryStageConfig)

dfLSStageConfig <- sql(vLSSqueryStageConfig)
vLSJSONStageConfig<-collect(dfLSStageConfig,"stage_config")
vLSTmpIDRDD<- data.frame("colname"="ID","coltype"="bigint")
dfLSAddIDColumn <- createDataFrame(vLSTmpIDRDD)

vLSNumSources <- ncol(vLSJSONStageConfig)

for (i in 1 : vLSNumSources)
{
  vLSSquerySource <- paste0("select stage_config.Source",i,".* from json.`",vLSFilePathUpload,"`") 
  dfLSJSONSource <- sql(vLSSquerySource)
  vLSCollectSource <- paste0("Source",i) 
  vLSSourceConfigPrm<-collect(dfLSJSONSource,  vLSCollectSource)
  vLSCSVPath <- vLSSourceConfigPrm$CSVPath
  print(" ************** Source ********************")
  print(paste0("for Source:",vLSCSVPath))
  vLSSourceFilePath <- paste(getwd(),vLSCSVPath,sep="") 
  dfLSSourceData <-fnReadFile(vFilePath=vLSSourceFilePath,vSource= "com.databricks.spark.csv",vInferSchema="FALSE",vHeader="true")
  vLSStgTablename <- vLSSourceConfigPrm$StgTablename
  vLSStructFilePath <- paste0(getwd(),"/Schema/","Source_",vLSStgTablename,"_Struct.csv") 
  dfSourceCastSchema <-fnReadFile(vFilePath=vLSStructFilePath,vSource= "com.databricks.spark.csv",vInferSchema="true",vHeader="true")
  
  if(class(dfLSSourceData)=="SparkDataFrame")
  {
   
  dfLSColNamesSource <- fnReadSchemaDF(dfLSSourceData,"Source")
  dfLSColNamesSource <- union(dfLSColNamesSource,dfLSAddIDColumn)
  dfLSSourceData<- fnAddID(dfLSSourceData,1)
  
  ###############################################
  vLSCheckStgTableExists<-'xx'
  vLSStgWriteMode<-vLSSourceConfigPrm$StgWriteMode 
  print(paste0("Write Mode is ",vLSStgWriteMode))
 
  if(identical(vLSStgWriteMode,"overwrite"))
  {
    vLSCheckStgTableExists<-'no'
    print(paste0(getwd(),vLSStgTablename,vLSCheckStgTableExists, " in cond 1"))
  }
  if(identical(vLSStgWriteMode,"append"))
  {
    vLSCheckStgTableExists<-fnCheckTableExists(vLSSourceConfigPrm)
    print(paste0(getwd(),vLSStgTablename,vLSCheckStgTableExists, " in cond 2"))
  }
  if(vLSCheckStgTableExists=='no')
  {
    print(paste0(getwd(),vLSStgTablename," stage table create"))
    vLSRsltSourceMismatch<-fnFindSourceMismatch(dfLSSourceData,vLSStructFilePath)
   
    if(count(vLSRsltSourceMismatch)>0)
    { vFindSourceMismatch<-"TRUE"}else{vFindSourceMismatch<-"FALSE"}
    
    if(identical(vFindSourceMismatch,"TRUE"))
    { 
      #fnWriteSourceMismatch<-function(dfSourceData,vCompareSchemaPath,vMapSchemaPath,dfStructSchema)
    print(paste0("All Source columns not found in schema file for: ",vLSCSVPath)) 
    next
    } 
    
    dfLSSourceDataMapped <- fnCastSourceToStage(dfSourceCastSchema,dfLSSourceData)
    
    vLSRsltWrite  <- fnWriteStage(dfLSSourceDataMapped,vLSSourceConfigPrm,vWSMode="overwrite")
    if( identical( vLSRsltWrite , "Success"))
    { vLSRsltWrite<- "Success" }else{vLSRsltWrite<- "Fail"}
    print(paste0(vLSSourceFilePath," write new stage status :  ",vLSRsltWrite))
  }
   if(vLSCheckStgTableExists=='yes')
    {
       
        vLSRsltSourceMismatch<-fnFindSourceMismatch(dfLSSourceData,vLSStructFilePath)
        showDF(vLSRsltSourceMismatch)
        if(count(vLSRsltSourceMismatch)>0)
        { vFindSourceMismatch<-"TRUE"}else{vFindSourceMismatch<-"FALSE"}
        
        if(identical(vFindSourceMismatch,"TRUE"))
        { 
          
          vLSCompareSchemaPath <- paste0(getwd(),"/Schema/",vLSStgTablename,"_CompareSourceSchema.csv") 
          vLSMapSchemaPath <- paste0(getwd(),"/Schema/",vLSStgTablename,"_MapSourceSchema.csv") 
          print(paste0(" Schema Mismatch for : ",vLSCSVPath , " write failed "))
          print(paste0("All Source columns not found in schema file for: ",vLSCSVPath)) 
          vWriteMismatchResult<-fnWriteSourceMismatch(dfLSSourceData,vLSCompareSchemaPath,vLSMapSchemaPath,dfSourceCastSchema)
          next
        } 
        
        
      
        
        ################################# Read Stage and Find Max #######################################
        
        dfLSStageData <- fnReadStage(vLSSourceConfigPrm)
        vLSStgMax<- fnGetMaxID(dfLSStageData)
        if(class(vLSStgMax)=="integer")
        {
          vLSStartVal<- vLSStgMax  + 1
        }else{vLSStartVal<-1}
        print(paste0("startval",as.integer(vLSStartVal)))
        ############################# Find Stage Mismatch #################################
        vLSColNamesStage <- fnReadSchemaDF(dfLSStageData,"Stage") 
        vLSRsltStgMismatch<-fnFindStageMismatch(dfLSStageData,vLSStructFilePath) 
        fnWriteStageMismatch
        if(identical(vLSRsltStgMismatch,"TRUE"))
        {
          #dfLSColNamesStg <- fnReadSchemaDF(dfLSSourceData,"Stage")
          vLSCompareSchemaPath <- paste0(getwd(),"/Schema/",vLSStgTablename,"_CompareStageSchema.csv") 
          vLSMapSchemaPath <- paste0(getwd(),"/Schema/",vLSStgTablename,"_MapStageSchema.csv") 
          print(paste0(" Schema Mismatch for : ",vLSCSVPath , " write failed "))
          print(paste0("All Source columns not found in schema file for: ",vLSCSVPath)) 
          vWriteMismatchResult<-fnWriteSourceMismatch(dfLSStageData,vLSCompareSchemaPath,vLSMapSchemaPath,dfSourceCastSchema)
          next
        }
        
        
        
        #dfLSMapSchema <-fnReadFile(vFilePath=vLSStructFilePath,vSource= "com.databricks.spark.csv") 
        vLSNonMatchDF <- filter(dfSourceCastSchema, "result !='Match'")
        vLSCountNonMatch <- count(vLSNonMatchDF) 
        print(paste0("non match count: ",vLSCountNonMatch))
        if(vLSCountNonMatch==0){
          print("schema with all matching columns")
          
          dfLSSourceData<- fnAddID(dfLSSourceData,vLSStartVal)  
          dfLSSourceDataMapped<-fnMappedDF(dfLSSourceData,vLSReadFilePath)
          
          vLSRsltWrite  <- fnWriteStage(dfLSSourceDataMapped,vLSSourceConfigPrm,vWSMode="append")
          if( identical( vLSRsltWrite , "Success"))
          { vLSRsltWrite<- "Success" }else{vLSRsltWrite<- "Fail"}
          print(paste0(vLSCSVPath," rslt write stage status :  ",vLSRsltWrite))
        }else{
          print("schema with non matching columns")
          
         ############################### Write Backup #############################
          vLSRsltWrite  <- fnWriteStageBackup(dfLSStageData,vLSSourceConfigPrm,vWSBMode="overwrite")
          print(paste0(vLSCSVPath," rslt write backup status :  ",vLSRsltWrite))
          
          ##################################  Write Stage with New Columns ############################
          
          dfLSSourceData<- fnAddID(dfLSSourceData,vLSStartVal)  
          dfLSSourceDataMapped<-fnMappedDF(dfLSSourceData,vLSStructFilePath)
          vLSRsltWrite  <- fnWriteStage(dfLSSourceDataMapped,vLSSourceConfigPrm,vWSMode="overwrite")
          if( identical( vLSRsltWrite , "Success"))
          { vLSRsltWrite<- "Success" }else{vLSRsltWrite<- "Fail"}
          print(paste0(vLSCSVPath," write stage with new col status :  ",vLSRsltWrite))
          
          vLSRsltWrite  <- fnWriteStage(dfLSStageData,vLSSourceConfigPrm,vWSMode="append")
          print(paste0(vLSCSVPath," write stage append status :  ",vLSRsltWrite))
          
          
        }
    }    
    
 
  }
}


-----------------------------------------------

transform

---------

# Reading JSON config file, get all tables and related details from it
LOG_DIR <- "D:\\DST_Repo\\trunk\\logs"
logs <- function(etype, msg)
{
  now <- paste0("[", Sys.time(), "]")
  msg <- paste(now, etype, ":", msg, "--\n")
  cat(
    file = paste0(LOG_DIR, "sparkr_logs.txt"),
    append = "TRUE",
    msg = msg
  )
}


errlog <- function(msg)
{
  now <- paste0("[", Sys.time(), "]")
  msg <- paste(now, "Error:", msg, "--\n")
  cat(
    file = paste0(LOG_DIR, "error_logs.txt"),
    append = "TRUE",
    msg = msg
  )
}



warlog <- function(msg)
{
  now <- paste0("[", Sys.time(), "]")
  msg <- paste(now, "warning:", msg, "--\n")
  cat(
    file = paste0(LOG_DIR, "warning_logs.txt"),
    append = "TRUE",
    msg = msg
  )
}

GenerateMAsterTable <- function() {
  resultGenMaster = tryCatch({
    vFilePathUpload <-
      paste(getwd(), "/Config/source_csv_config.json", sep = "")
    vSqueryStageConfig <-
      paste0("select stage_config.* from json.`", vFilePathUpload, "`")
    #sparkR.stop()
    dfStageConfig <- sql(vSqueryStageConfig)
    vRDFJSONStageConfig <- collect(dfStageConfig, "stage_config")
    
    vErrorMsg <- "NULL"
    vNumSources <- ncol(vRDFJSONStageConfig)
    
    # read each table names from JSON
    for (i in 1:vNumSources)
    {
      vSquerySource <-
        paste0("select stage_config.Source",
               i,
               ".* from json.`",
               vFilePathUpload,
               "`")
      dfJSONSource <- sql(vSquerySource)
      vCollectSource <- paste0("Source", i)
      vSourceConfigPrm <- collect(dfJSONSource, vCollectSource)
      vStgTablename <- vSourceConfigPrm$StgTablename
      vSourceStructPath <-
        paste0(getwd(),
               "/Schema/",
               "Source_",
               vStgTablename,
               "_Struct.csv")
      print(vSourceStructPath)
      dfSourceCastSchema <-
        fnReadFile(vFilePath = vSourceStructPath, vSource = "com.databricks.spark.csv")
      dfLSStageData <- fnReadStage(vSourceConfigPrm)
      createOrReplaceTempView(dfLSStageData, vStgTablename)
      squery <- paste0("select * from ", vStgTablename, " limit 5")
      tmpdf <- sql(squery)
    }
    
    #########################   transform ################################
    
    df_AR_Invoice_All <- sql(
      "Select x.*,
      y.du_description,
      a.cocd_description,
      b.busa_description,
      c.payt_description,
      d.rcd_description,
      e.description typ_description,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-07-31' AND clearing > '2012-07-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-07-31' THEN amountindc
      ELSE NULL
      END AS to_jul_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-07-31' AND clearing > '2012-07-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-07-31' AND '2012-07-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jul_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-07-31' AND clearing > '2012-07-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-07-31' AND '2012-07-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jul_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-08-31' AND clearing > '2012-08-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-08-31' THEN amountindc
      ELSE NULL
      END AS to_aug_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-08-31' AND clearing > '2012-08-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-08-31' AND '2012-08-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_aug_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-08-31' AND clearing > '2012-08-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-08-31' AND '2012-08-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_aug_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-09-30' AND clearing > '2012-09-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-09-30' THEN amountindc
      ELSE NULL
      END AS to_sep_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-09-30' AND clearing > '2012-09-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-09-30' AND '2012-09-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_sep_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-09-30' AND clearing > '2012-09-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-09-30' AND '2012-09-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_sep_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-10-31' AND clearing > '2012-10-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-10-31' THEN amountindc
      ELSE NULL
      END AS to_oct_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-10-31' AND clearing > '2012-10-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-10-31' AND '2012-10-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_oct_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-10-31' AND clearing > '2012-10-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-10-31' AND '2012-10-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_oct_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-11-30' AND clearing > '2012-11-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-11-30' THEN amountindc
      ELSE NULL
      END AS to_nov_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-11-30' AND clearing > '2012-11-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-11-30' AND '2012-11-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_nov_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-11-30' AND clearing > '2012-11-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-11-30' AND '2012-11-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_nov_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-12-31' AND clearing > '2012-12-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-12-31' THEN amountindc
      ELSE NULL
      END AS to_dec_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-12-31' AND clearing > '2012-12-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-12-31' AND '2012-12-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_dec_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2012-12-31' AND clearing > '2012-12-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2012-12-31' AND '2012-12-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_dec_2012,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-01-31' AND clearing > '2013-01-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-01-31' THEN amountindc
      ELSE NULL
      END AS to_jan_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-01-31' AND clearing > '2013-01-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-01-31' AND '2013-01-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jan_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-01-31' AND clearing > '2013-01-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-01-31' AND '2013-01-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jan_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-02-28' AND clearing > '2013-02-28' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-02-28' THEN amountindc
      ELSE NULL
      END AS to_feb_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-02-28' AND clearing > '2013-02-28' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-02-28' AND '2013-02-28' > netduedt THEN amountindc
      ELSE NULL
      END AS od_feb_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-02-28' AND clearing > '2013-02-28' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-02-28' AND '2013-02-28' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_feb_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-03-31' AND clearing > '2013-03-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-03-31' THEN amountindc
      ELSE NULL
      END AS to_mar_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-03-31' AND clearing > '2013-03-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-03-31' AND '2013-03-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_mar_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-03-31' AND clearing > '2013-03-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-03-31' AND '2013-03-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_mar_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-04-30' AND clearing > '2013-04-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-04-30' THEN amountindc
      ELSE NULL
      END AS to_apr_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-04-30' AND clearing > '2013-04-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-04-30' AND '2013-04-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_apr_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-04-30' AND clearing > '2013-04-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-04-30' AND '2013-04-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_apr_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-05-31' AND clearing > '2013-05-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-05-31' THEN amountindc
      ELSE NULL
      END AS to_may_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-05-31' AND clearing > '2013-05-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-05-31' AND '2013-05-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_may_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-05-31' AND clearing > '2013-05-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-05-31' AND '2013-05-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_may_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-06-30' AND clearing > '2013-06-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-06-30' THEN amountindc
      ELSE NULL
      END AS to_jun_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-06-30' AND clearing > '2013-06-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-06-30' AND '2013-06-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jun_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-06-30' AND clearing > '2013-06-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-06-30' AND '2013-06-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jun_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-07-31' AND clearing > '2013-07-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-07-31' THEN amountindc
      ELSE NULL
      END AS to_jul_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-07-31' AND clearing > '2013-07-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-07-31' AND '2013-07-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jul_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-07-31' AND clearing > '2013-07-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-07-31' AND '2013-07-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jul_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-08-31' AND clearing > '2013-08-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-08-31' THEN amountindc
      ELSE NULL
      END AS to_aug_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-08-31' AND clearing > '2013-08-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-08-31' AND '2013-08-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_aug_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-08-31' AND clearing > '2013-08-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-08-31' AND '2013-08-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_aug_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-09-30' AND clearing > '2013-09-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-09-30' THEN amountindc
      ELSE NULL
      END AS to_sep_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-09-30' AND clearing > '2013-09-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-09-30' AND '2013-09-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_sep_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-09-30' AND clearing > '2013-09-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-09-30' AND '2013-09-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_sep_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-10-31' AND clearing > '2013-10-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-10-31' THEN amountindc
      ELSE NULL
      END AS to_oct_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-10-31' AND clearing > '2013-10-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-10-31' AND '2013-10-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_oct_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-10-31' AND clearing > '2013-10-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-10-31' AND '2013-10-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_oct_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-11-30' AND clearing > '2013-11-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-11-30' THEN amountindc
      ELSE NULL
      END AS to_nov_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-11-30' AND clearing > '2013-11-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-11-30' AND '2013-11-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_nov_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-11-30' AND clearing > '2013-11-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-11-30' AND '2013-11-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_nov_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-12-31' AND clearing > '2013-12-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-12-31' THEN amountindc
      ELSE NULL
      END AS to_dec_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-12-31' AND clearing > '2013-12-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-12-31' AND '2013-12-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_dec_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2013-12-31' AND clearing > '2013-12-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2013-12-31' AND '2013-12-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_dec_2013,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-01-31' AND clearing > '2014-01-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-01-31' THEN amountindc
      ELSE NULL
      END AS to_jan_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-01-31' AND clearing > '2014-01-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-01-31' AND '2014-01-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jan_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-01-31' AND clearing > '2014-01-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-01-31' AND '2014-01-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jan_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-02-28' AND clearing > '2014-02-28' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-02-28' THEN amountindc
      ELSE NULL
      END AS to_feb_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-02-28' AND clearing > '2014-02-28' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-02-28' AND '2014-02-28' > netduedt THEN amountindc
      ELSE NULL
      END AS od_feb_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-02-28' AND clearing > '2014-02-28' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-02-28' AND '2014-02-28' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_feb_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-03-31' AND clearing > '2014-03-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-03-31' THEN amountindc
      ELSE NULL
      END AS to_mar_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-03-31' AND clearing > '2014-03-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-03-31' AND '2014-03-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_mar_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-03-31' AND clearing > '2014-03-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-03-31' AND '2014-03-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_mar_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-04-30' AND clearing > '2014-04-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-04-30' THEN amountindc
      ELSE NULL
      END AS to_apr_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-04-30' AND clearing > '2014-04-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-04-30' AND '2014-04-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_apr_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-04-30' AND clearing > '2014-04-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-04-30' AND '2014-04-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_apr_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-05-31' AND clearing > '2014-05-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-05-31' THEN amountindc
      ELSE NULL
      END AS to_may_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-05-31' AND clearing > '2014-05-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-05-31' AND '2014-05-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_may_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-05-31' AND clearing > '2014-05-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-05-31' AND '2014-05-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_may_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-06-30' AND clearing > '2014-06-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-06-30' THEN amountindc
      ELSE NULL
      END AS to_jun_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-06-30' AND clearing > '2014-06-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-06-30' AND '2014-06-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jun_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-06-30' AND clearing > '2014-06-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-06-30' AND '2014-06-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jun_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-07-31' AND clearing > '2014-07-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-07-31' THEN amountindc
      ELSE NULL
      END AS to_jul_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-07-31' AND clearing > '2014-07-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-07-31' AND '2014-07-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jul_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-07-31' AND clearing > '2014-07-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-07-31' AND '2014-07-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jul_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-08-31' AND clearing > '2014-08-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-08-31' THEN amountindc
      ELSE NULL
      END AS to_aug_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-08-31' AND clearing > '2014-08-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-08-31' AND '2014-08-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_aug_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-08-31' AND clearing > '2014-08-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-08-31' AND '2014-08-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_aug_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-09-30' AND clearing > '2014-09-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-09-30' THEN amountindc
      ELSE NULL
      END AS to_sep_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-09-30' AND clearing > '2014-09-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-09-30' AND '2014-09-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_sep_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-09-30' AND clearing > '2014-09-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-09-30' AND '2014-09-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_sep_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-10-31' AND clearing > '2014-10-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-10-31' THEN amountindc
      ELSE NULL
      END AS to_oct_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-10-31' AND clearing > '2014-10-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-10-31' AND '2014-10-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_oct_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-10-31' AND clearing > '2014-10-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-10-31' AND '2014-10-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_oct_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-11-30' AND clearing > '2014-11-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-11-30' THEN amountindc
      ELSE NULL
      END AS to_nov_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-11-30' AND clearing > '2014-11-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-11-30' AND '2014-11-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_nov_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-11-30' AND clearing > '2014-11-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-11-30' AND '2014-11-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_nov_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-12-31' AND clearing > '2014-12-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-12-31' THEN amountindc
      ELSE NULL
      END AS to_dec_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-12-31' AND clearing > '2014-12-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-12-31' AND '2014-12-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_dec_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2014-12-31' AND clearing > '2014-12-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2014-12-31' AND '2014-12-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_dec_2014,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-01-31' AND clearing > '2015-01-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-01-31' THEN amountindc
      ELSE NULL
      END AS to_jan_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-01-31' AND clearing > '2015-01-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-01-31' AND '2015-01-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jan_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-01-31' AND clearing > '2015-01-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-01-31' AND '2015-01-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jan_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-02-28' AND clearing > '2015-02-28' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-02-28' THEN amountindc
      ELSE NULL
      END AS to_feb_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-02-28' AND clearing > '2015-02-28' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-02-28' AND '2015-02-28' > netduedt THEN amountindc
      ELSE NULL
      END AS od_feb_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-02-28' AND clearing > '2015-02-28' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-02-28' AND '2015-02-28' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_feb_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-03-31' AND clearing > '2015-03-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-03-31' THEN amountindc
      ELSE NULL
      END AS to_mar_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-03-31' AND clearing > '2015-03-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-03-31' AND '2015-03-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_mar_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-03-31' AND clearing > '2015-03-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-03-31' AND '2015-03-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_mar_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-04-30' AND clearing > '2015-04-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-04-30' THEN amountindc
      ELSE NULL
      END AS to_apr_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-04-30' AND clearing > '2015-04-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-04-30' AND '2015-04-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_apr_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-04-30' AND clearing > '2015-04-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-04-30' AND '2015-04-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_apr_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-05-31' AND clearing > '2015-05-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-05-31' THEN amountindc
      ELSE NULL
      END AS to_may_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-05-31' AND clearing > '2015-05-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-05-31' AND '2015-05-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_may_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-05-31' AND clearing > '2015-05-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-05-31' AND '2015-05-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_may_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-06-30' AND clearing > '2015-06-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-06-30' THEN amountindc
      ELSE NULL
      END AS to_jun_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-06-30' AND clearing > '2015-06-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-06-30' AND '2015-06-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jun_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-06-30' AND clearing > '2015-06-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-06-30' AND '2015-06-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jun_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-07-31' AND clearing > '2015-07-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-07-31' THEN amountindc
      ELSE NULL
      END AS to_jul_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-07-31' AND clearing > '2015-07-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-07-31' AND '2015-07-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jul_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-07-31' AND clearing > '2015-07-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-07-31' AND '2015-07-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jul_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-08-31' AND clearing > '2015-08-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-08-31' THEN amountindc
      ELSE NULL
      END AS to_aug_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-08-31' AND clearing > '2015-08-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-08-31' AND '2015-08-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_aug_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-08-31' AND clearing > '2015-08-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-08-31' AND '2015-08-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_aug_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-09-30' AND clearing > '2015-09-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-09-30' THEN amountindc
      ELSE NULL
      END AS to_sep_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-09-30' AND clearing > '2015-09-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-09-30' AND '2015-09-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_sep_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-09-30' AND clearing > '2015-09-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-09-30' AND '2015-09-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_sep_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-10-31' AND clearing > '2015-10-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-10-31' THEN amountindc
      ELSE NULL
      END AS to_oct_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-10-31' AND clearing > '2015-10-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-10-31' AND '2015-10-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_oct_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-10-31' AND clearing > '2015-10-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-10-31' AND '2015-10-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_oct_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-11-30' AND clearing > '2015-11-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-11-30' THEN amountindc
      ELSE NULL
      END AS to_nov_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-11-30' AND clearing > '2015-11-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-11-30' AND '2015-11-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_nov_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-11-30' AND clearing > '2015-11-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-11-30' AND '2015-11-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_nov_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-12-31' AND clearing > '2015-12-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-12-31' THEN amountindc
      ELSE NULL
      END AS to_dec_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-12-31' AND clearing > '2015-12-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-12-31' AND '2015-12-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_dec_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2015-12-31' AND clearing > '2015-12-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2015-12-31' AND '2015-12-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_dec_2015,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-01-31' AND clearing > '2016-01-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-01-31' THEN amountindc
      ELSE NULL
      END AS to_jan_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-01-31' AND clearing > '2016-01-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-01-31' AND '2016-01-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jan_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-01-31' AND clearing > '2016-01-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-01-31' AND '2016-01-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jan_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-02-29' AND clearing > '2016-02-29' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-02-29' THEN amountindc
      ELSE NULL
      END AS to_feb_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-02-29' AND clearing > '2016-02-29' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-02-29' AND '2016-02-29' > netduedt THEN amountindc
      ELSE NULL
      END AS od_feb_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-02-29' AND clearing > '2016-02-29' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-02-29' AND '2016-02-29' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_feb_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-03-31' AND clearing > '2016-03-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-03-31' THEN amountindc
      ELSE NULL
      END AS to_mar_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-03-31' AND clearing > '2016-03-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-03-31' AND '2016-03-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_mar_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-03-31' AND clearing > '2016-03-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-03-31' AND '2016-03-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_mar_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-04-30' AND clearing > '2016-04-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-04-30' THEN amountindc
      ELSE NULL
      END AS to_apr_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-04-30' AND clearing > '2016-04-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-04-30' AND '2016-04-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_apr_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-04-30' AND clearing > '2016-04-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-04-30' AND '2016-04-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_apr_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-05-31' AND clearing > '2016-05-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-05-31' THEN amountindc
      ELSE NULL
      END AS to_may_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-05-31' AND clearing > '2016-05-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-05-31' AND '2016-05-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_may_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-05-31' AND clearing > '2016-05-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-05-31' AND '2016-05-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_may_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-06-30' AND clearing > '2016-06-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-06-30' THEN amountindc
      ELSE NULL
      END AS to_jun_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-06-30' AND clearing > '2016-06-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-06-30' AND '2016-06-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jun_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-06-30' AND clearing > '2016-06-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-06-30' AND '2016-06-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jun_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-07-31' AND clearing > '2016-07-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-07-31' THEN amountindc
      ELSE NULL
      END AS to_jul_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-07-31' AND clearing > '2016-07-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-07-31' AND '2016-07-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_jul_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-07-31' AND clearing > '2016-07-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-07-31' AND '2016-07-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_jul_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-08-31' AND clearing > '2016-08-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-08-31' THEN amountindc
      ELSE NULL
      END AS to_aug_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-08-31' AND clearing > '2016-08-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-08-31' AND '2016-08-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_aug_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-08-31' AND clearing > '2016-08-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-08-31' AND '2016-08-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_aug_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-09-30' AND clearing > '2016-09-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-09-30' THEN amountindc
      ELSE NULL
      END AS to_sep_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-09-30' AND clearing > '2016-09-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-09-30' AND '2016-09-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_sep_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-09-30' AND clearing > '2016-09-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-09-30' AND '2016-09-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_sep_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-10-31' AND clearing > '2016-10-31' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-10-31' THEN amountindc
      ELSE NULL
      END AS to_oct_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-10-31' AND clearing > '2016-10-31' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-10-31' AND '2016-10-31' > netduedt THEN amountindc
      ELSE NULL
      END AS od_oct_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-10-31' AND clearing > '2016-10-31' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-10-31' AND '2016-10-31' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_oct_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-11-30' AND clearing > '2016-11-30' THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-11-30' THEN amountindc
      ELSE NULL
      END AS to_nov_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-11-30' AND clearing > '2016-11-30' AND clearing > netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-11-30' AND '2016-11-30' > netduedt THEN amountindc
      ELSE NULL
      END AS od_nov_2016,
      CASE
      WHEN clearing IS NOT NULL AND docdate <= '2016-11-30' AND clearing > '2016-11-30' AND clearing <= netduedt THEN amountindc
      WHEN clearing IS NULL AND docdate <= '2016-11-30' AND '2016-11-30' <= netduedt THEN amountindc
      ELSE NULL
      END AS nd_nov_2016
      from tbl_AR_Invoice x left join tbl_du y on y.du=x.du left join tbl_cocd a on a.cocd=x.cocd
      left join tbl_busa b on b.busa=x.busa left join tbl_payterm c on c.payt=x.payt left join tbl_refrence_rcd d on d.rcd=x.rcd
      left join tbl_regrence_typ e on e.typ=x.typ"
    )
    
    
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'avg_days_to_pay_from_inv_date',
        datediff(df_AR_Invoice_All$clearing, df_AR_Invoice_All$entrydate)
      )
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'avg_days_to_pay_from_due_date',
        datediff(df_AR_Invoice_All$clearing, df_AR_Invoice_All$netduedt)
      )
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'avg_days_to_pay_from_due_date',
        datediff(df_AR_Invoice_All$clearing, df_AR_Invoice_All$netduedt)
      )
    df_AR_Invoice_All <-
      withColumn(df_AR_Invoice_All,
                 'fiscaldate',
                 concat_ws(
                   ".",
                   ifelse(
                     cast(length(cast(
                       month(add_months(df_AR_Invoice_All$entrydate, 6)), "string"
                     )), "string") == "1",
                     concat(lit("00"), cast((
                       cast(month(
                         add_months(df_AR_Invoice_All$entrydate, 6)
                       ), "string")
                     ), "string")),
                     ifelse(cast(length(
                       cast(month(
                         add_months(df_AR_Invoice_All$entrydate, 6)
                       ), "string")
                     ), "string") == "2", concat(lit("0"), cast((cast(month(
                       add_months(df_AR_Invoice_All$entrydate, 6)
                     ), "string")), "string"
                     )), lit(""))
                   ),
                   cast(year(
                     add_months(df_AR_Invoice_All$entrydate, 6)
                   ), "string")
                 ))
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'delay_amount',
        ifelse(
          df_AR_Invoice_All$clearing > df_AR_Invoice_All$netduedt,
          df_AR_Invoice_All$amountindc,
          NULL
        )
      )
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        "delay",
        ifelse(
          df_AR_Invoice_All$clearing > df_AR_Invoice_All$netduedt,
          lit("Pymt Delay"),
          ifelse(
            datediff(df_AR_Invoice_All$clearing, df_AR_Invoice_All$netduedt) == 0 ,
            lit("Paid on time"),
            ifelse(
              df_AR_Invoice_All$clearing <  df_AR_Invoice_All$netduedt,
              "Paid early",
              NULL
            )
          )
        )
      )
    asOfDate <-
      cast(lit("2016-11-30"), "date")
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'overdue_ageing_in_days',
        datediff(asOfDate , df_AR_Invoice_All$netduedt)
      )
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'AR_Ageing_in_days',
        datediff(asOfDate, df_AR_Invoice_All$docdate)
      )
    df_AR_Invoice_All <-
      withColumn(df_AR_Invoice_All, 'cleared_flag', ifelse((
        is.null(df_AR_Invoice_All$clearing) |
          is.null(df_AR_Invoice_All$clrngdoc)
      ),
      lit("open"),
      lit("closed")
      ))
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'ar_ageing_bucket',
        ifelse(
          datediff(asOfDate , df_AR_Invoice_All$docdate) > 0 &
            datediff(asOfDate , df_AR_Invoice_All$docdate) <= 30 &
            (
              is.null(df_AR_Invoice_All$clearing) |
                        is.null(df_AR_Invoice_All$clrngdoc)
            ),
          lit("0-30"),
          ifelse(
            datediff(asOfDate , df_AR_Invoice_All$docdate) > 30 &
              datediff(asOfDate , df_AR_Invoice_All$docdate)  <= 60 &
              (
                is.null(df_AR_Invoice_All$clearing) |
              is.null(df_AR_Invoice_All$clrngdoc)
              ),
            lit("30-60"),
            ifelse(
              datediff(asOfDate , df_AR_Invoice_All$docdate)  > 60 &
                datediff(asOfDate , df_AR_Invoice_All$docdate)  <= 90 &
                (
                  is.null(df_AR_Invoice_All$clearing) |
                            is.null(df_AR_Invoice_All$clrngdoc)
                ),
              lit("60-90"),
              ifelse(
                datediff(asOfDate , df_AR_Invoice_All$docdate)  > 90 &
                  (
                    is.null(df_AR_Invoice_All$clearing) |
                  is.null(df_AR_Invoice_All$clrngdoc)
                  ) ,
                lit("90+"),
                lit(NULL)
              )
            )
          )
        )
      )
    df_AR_Invoice_All <-
      withColumn(
        df_AR_Invoice_All,
        'overdue_ageing_bucket',
        ifelse(
          datediff(asOfDate , df_AR_Invoice_All$netduedt) <= 0,
          lit("Not Due"),
          ifelse(
            datediff(asOfDate , df_AR_Invoice_All$netduedt) > 0 &
              datediff(asOfDate , df_AR_Invoice_All$netduedt) <= 30 &
              (
                is.null(df_AR_Invoice_All$clearing) |
                          is.null(df_AR_Invoice_All$clrngdoc)
              ),
            lit("0-30"),
            ifelse(
              datediff(asOfDate , df_AR_Invoice_All$netduedt) > 30 &
                datediff(asOfDate , df_AR_Invoice_All$netduedt)  <= 60 &
                (  is.null(df_AR_Invoice_All$clearing) |
                     is.null(df_AR_Invoice_All$clrngdoc)
                ),
              lit("30-60"),
              ifelse(
                datediff(asOfDate , df_AR_Invoice_All$netduedt)  > 60 &
                  datediff(asOfDate , df_AR_Invoice_All$netduedt)  <= 90 &
                  (
                    is.null(df_AR_Invoice_All$clearing) |
                      is.null(df_AR_Invoice_All$clrngdoc)
                  ),
                lit("60-90"),
                ifelse(
                  datediff(asOfDate , df_AR_Invoice_All$netduedt)  > 90 &
                    (
                      is.null(df_AR_Invoice_All$clearing) |
                        is.null(df_AR_Invoice_All$clrngdoc)
                    ) ,
                  lit("90+"),
                  lit(NULL)
                )
              )
            )
          )
        )
      )
    #showDF(df_AR_Invoice_All,10)
    #columns(df_AR_Invoice_All)
    createOrReplaceTempView(df_AR_Invoice_All, "df_AR_Invoice_All")
    
    vWSBStgTablename <- "master_table"
    vWSBHost <- vSourceConfigPrm$StgDBHost
    vWSBport <- vSourceConfigPrm$StgDBport
    vWSBName <- vSourceConfigPrm$StgDBName
    vWSBusername <- vSourceConfigPrm$StgDBusername
    vWSBpassword <- vSourceConfigPrm$StgDBpassword
    vWSBsource <- vSourceConfigPrm$StgDBsource
    
    rslt_write_master <-
      fnWriteJDBC(
        vData = df_AR_Invoice_All,
        vHost = vWSBHost,
        vPort = vWSBport,
        vDBName = vWSBName,
        vTableName = vWSBStgTablename,
        vUserName = vWSBusername,
        vPassword = vWSBpassword,
        vSource = vWSBsource,
        vMode = "overwrite"
      )
  },
  warning = function(w) {
    Status <- paste("error occured in resultGenMaster", w)
    warlog(Status)
  },
  error = function(e)   {
    Status <- paste("error occured in resultGenMaster", e)
    errlog(Status)
  })
  return (resultGenMaster)
  
  
}

#GenerateMAsterTable()
################################ ################################ ################################
generate_total_aggregated_data <- function() {
  get_all_rel <-
    sql(" SELECT * FROM df_AR_Invoice_All WHERE typ IN('RV', 'DR', 'RB', 'DG')")
  createOrReplaceTempView(get_all_rel, "get_all_rel")
  
  # aggregate data before 2012-2015 based upon account & fiscaldate
  join_query_get_bef16_data <-
    sql(
      "SELECT account  , fiscaldate  , SUM(to_jul_2012) AS to_jul_2012, SUM(to_aug_2012) AS to_aug_2012, SUM(to_sep_2012) AS to_sep_2012, SUM(to_oct_2012) AS to_oct_2012, SUM(to_nov_2012) AS to_nov_2012, SUM(to_dec_2012) AS to_dec_2012, SUM(to_jan_2013) AS to_jan_2013, SUM(to_feb_2013) AS to_feb_2013, SUM(to_mar_2013) AS to_mar_2013, SUM(to_apr_2013) AS to_apr_2013, SUM(to_may_2013) AS to_may_2013, SUM(to_jun_2013) AS to_jun_2013, SUM(to_jul_2013) AS to_jul_2013, SUM(to_aug_2013) AS to_aug_2013, SUM(to_sep_2013) AS to_sep_2013, SUM(to_oct_2013) AS to_oct_2013, SUM(to_nov_2013) AS to_nov_2013, SUM(to_dec_2013) AS to_dec_2013, SUM(to_jan_2014) AS to_jan_2014, SUM(to_feb_2014) AS to_feb_2014, SUM(to_mar_2014) AS to_mar_2014, SUM(to_apr_2014) AS to_apr_2014, SUM(to_may_2014) AS to_may_2014, SUM(to_jun_2014) AS to_jun_2014, SUM(to_jul_2014) AS to_jul_2014, SUM(to_aug_2014) AS to_aug_2014, SUM(to_sep_2014) AS to_sep_2014, SUM(to_oct_2014) AS to_oct_2014, SUM(to_nov_2014) AS to_nov_2014, SUM(to_dec_2014) AS to_dec_2014, SUM(to_jan_2015) AS to_jan_2015, SUM(to_feb_2015) AS to_feb_2015, SUM(to_mar_2015) AS to_mar_2015, SUM(to_apr_2015) AS to_apr_2015, SUM(to_may_2015) AS to_may_2015, SUM(to_jun_2015) AS to_jun_2015, SUM(to_jul_2015) AS to_jul_2015, SUM(to_aug_2015) AS to_aug_2015, SUM(to_sep_2015) AS to_sep_2015, SUM(to_oct_2015) AS to_oct_2015, SUM(to_nov_2015) AS to_nov_2015, SUM(to_dec_2015) AS to_dec_2015 FROM get_all_rel p GROUP BY account,fiscaldate"
    )
  
  # aggregate data for 2016 based upon account & fiscaldate
  join_query_get_2016_data <-
    sql(
      "SELECT account  , fiscaldate , SUM(to_jan_2016) AS to_jan_2016, SUM(to_feb_2016) AS to_feb_2016, SUM(to_mar_2016) AS to_mar_2016, SUM(to_apr_2016) AS to_apr_2016, SUM(to_may_2016) AS to_may_2016, SUM(to_jun_2016) AS to_jun_2016, SUM(to_jul_2016) AS to_jul_2016, SUM(to_aug_2016) AS to_aug_2016, SUM(to_sep_2016) AS to_sep_2016, SUM(to_oct_2016) AS to_oct_2016, SUM(to_nov_2016) AS to_nov_2016 FROM  get_all_rel  GROUP BY account,fiscaldate"
    )
  
  new_comb_quer <-
    merge(join_query_get_bef16_data, join_query_get_2016_data)
  
  createOrReplaceTempView(new_comb_quer, "total_aggregated_data")
  
}

# generate_total_aggregated_data()

#showDF(s,2 )
# ----------------------------------------------------------------------------------------------------------------


# # --------- Create model_account_delay_n_amount_of_customer summary table  1 ----
create_model_account_delay_n_amount_of_customer <- function() {
  model_account_delay_n_amount_of_customer <-
    sql(
      "SELECT delay_amount.* FROM (
      SELECT g.account,
      g.payt_description,
      g.payt,
      SUM(amountindc) AS delay_amount,
      g.fiscaldate,
      CASE
      WHEN	SUBSTR(fiscaldate, 1, 3) >=1 AND SUBSTR(fiscaldate, 1, 3) <=1 THEN 'Q1'
      WHEN	SUBSTR(fiscaldate, 1, 3) >=4 AND SUBSTR(fiscaldate, 1, 3) <=6 THEN 'Q2'
      WHEN	SUBSTR(fiscaldate, 1, 3) >=7 AND SUBSTR(fiscaldate, 1, 3) <=9 THEN 'Q3'
      WHEN	SUBSTR(fiscaldate, 1, 3) >=10 AND SUBSTR(fiscaldate, 1, 3) <=12 THEN 'Q4'
      END AS quaters,
      SUBSTR(fiscaldate, 5, 8) AS years
      FROM get_all_rel g
      WHERE delay = 'Pymt Delay'
      GROUP BY payt, account, payt_description, fiscaldate) AS delay_amount
      LEFT JOIN ( SELECT account,
      payt,
      SUM(amountindc) AS sum_amount,
      fiscaldate
      FROM get_all_rel
      GROUP BY payt, account, fiscaldate) AS total_amount
      ON delay_amount.account = total_amount.account
      AND delay_amount.payt = total_amount.payt AND delay_amount.fiscaldate = total_amount.fiscaldate"
  )
  
  #showDF(model_account_delay_n_amount_of_customer)
  
  rslt_write_master <-
    fnWriteJDBC(
      model_account_delay_n_amount_of_customer,
      vHost = vWSBHost,
      vPort = vWSBport,
      vDBName = vWSBName,
      vTableName = "model_account_delay_n_amount_of_customer",
      vUserName = vWSBusername,
      vPassword = vWSBpassword,
      vSource = vWSBsource,
      vMode = "overwrite"
    )
  
}

#  create_model_account_delay_n_amount_of_customer()

# --------- Create model_account_delay_n_amount_of_customer summary table END ----
# -----------------------------------------------------------------------------------------

#
create_tt_account_monthwise_paymentinfo_r <- function() {
  tt_account_monthwise_paymentinfo_r <-
    sql(
      "SELECT t.account, t.fiscaldate,
      CASE
      WHEN SUBSTR(t.fiscaldate, 1, 3) >= 1 AND SUBSTR(t.fiscaldate, 1, 3) <= 3 THEN 'Q1'
      WHEN SUBSTR(t.fiscaldate, 1, 3) >= 4 AND SUBSTR(t.fiscaldate, 1, 3) <= 6 THEN 'Q2'
      WHEN SUBSTR(t.fiscaldate, 1, 3) >= 7 AND SUBSTR(t.fiscaldate, 1, 3) <= 9 THEN 'Q3'
      WHEN SUBSTR(t.fiscaldate, 1, 3) >= 10 AND SUBSTR(t.fiscaldate, 1, 3) <= 12 THEN 'Q4'
      ELSE NULL
      END AS quaters,
      SUBSTR(t.fiscaldate, 5, 8) AS years,
      invoice.total_invoice_count,
      invoice.total_order_amount,
      delay_invoice.invoice_delay_count,
      delay_invoice.total_delay_amount,
      open_invoice.invoice_open_count,
      open_invoice.total_open_amount
      FROM FROM get_all_rel t
      LEFT JOIN ( SELECT account as account_toa, COUNT(*) AS total_invoice_count,  fiscaldate as fiscaldate_toa, SUM(amountindc) AS total_order_amount
      FROM get_all_rel  GROUP BY account, fiscaldate) invoice ON t.account = invoice.account_toa AND t.fiscaldate = invoice.fiscaldate_toa
      LEFT JOIN ( SELECT account as account_di, COUNT(*) AS invoice_delay_count,  fiscaldate as fiscaldate_di, SUM(amountindc) AS total_delay_amount FROM get_all_rel
      WHERE delay = 'Pymt Delay'
      GROUP BY account, fiscaldate) delay_invoice ON t.account = delay_invoice.account_di AND t.fiscaldate = delay_invoice.fiscaldate_di
      LEFT JOIN ( SELECT account as account_oi,
      COUNT(*) AS invoice_open_count,
      fiscaldate as fiscaldate_oi ,
      SUM(amountindc) AS total_open_amount
      FROM get_all_rel
      WHERE cleared_flag = 'open'
      GROUP BY account, fiscaldate) open_invoice ON t.account = open_invoice.account_oi AND t.fiscaldate = open_invoice.fiscaldate_oi"
    )
  
  tt_account_monthwise_paymentinfo_l <-
    sql("SELECT * from total_aggregated_data")
  
  new_comb_quer2 <-
    join(
      tt_account_monthwise_paymentinfo_r,
      tt_account_monthwise_paymentinfo_l,
      tt_account_monthwise_paymentinfo_r$account == tt_account_monthwise_paymentinfo_l$account_x &
        tt_account_monthwise_paymentinfo_r$fiscaldate == tt_account_monthwise_paymentinfo_l$fiscaldate_x
    )
  
  createOrReplaceTempView(new_comb_quer2, "total_aggregated_data2")
  
  tt_account_monthwise_paymentinfo_final <-
    sql("SELECT * from total_aggregated_data2")
  
  rslt_write_master <-
    fnWriteJDBC(
      tt_account_monthwise_paymentinfo_final,
      vHost = vWSBHost,
      vPort = vWSBport,
      vDBName = vWSBName,
      vTableName = "tt_account_monthwise_paymentinfo",
      vUserName = vWSBusername,
      vPassword = vWSBpassword,
      vSource = vWSBsource,
      vMode = "overwrite"
    )
}

# create_tt_account_monthwise_paymentinfo_r()
# ------------------------------------------------------------------------------------

create_view_customer_outstanding <- function() {
  join_query_get_bef16_data_outstanding <-
    sql(
      "SELECT account, SUM(to_jul_2012) AS to_jul_2012, SUM(to_aug_2012) AS to_aug_2012, SUM(to_sep_2012) AS to_sep_2012, SUM(to_oct_2012) AS to_oct_2012, SUM(to_nov_2012) AS to_nov_2012, SUM(to_dec_2012) AS to_dec_2012, SUM(to_jan_2013) AS to_jan_2013, SUM(to_feb_2013) AS to_feb_2013, SUM(to_mar_2013) AS to_mar_2013, SUM(to_apr_2013) AS to_apr_2013, SUM(to_may_2013) AS to_may_2013, SUM(to_jun_2013) AS to_jun_2013, SUM(to_jul_2013) AS to_jul_2013, SUM(to_aug_2013) AS to_aug_2013, SUM(to_sep_2013) AS to_sep_2013, SUM(to_oct_2013) AS to_oct_2013, SUM(to_nov_2013) AS to_nov_2013, SUM(to_dec_2013) AS to_dec_2013, SUM(to_jan_2014) AS to_jan_2014, SUM(to_feb_2014) AS to_feb_2014, SUM(to_mar_2014) AS to_mar_2014, SUM(to_apr_2014) AS to_apr_2014, SUM(to_may_2014) AS to_may_2014, SUM(to_jun_2014) AS to_jun_2014, SUM(to_jul_2014) AS to_jul_2014, SUM(to_aug_2014) AS to_aug_2014, SUM(to_sep_2014) AS to_sep_2014, SUM(to_oct_2014) AS to_oct_2014, SUM(to_nov_2014) AS to_nov_2014, SUM(to_dec_2014) AS to_dec_2014, SUM(to_jan_2015) AS to_jan_2015, SUM(to_feb_2015) AS to_feb_2015, SUM(to_mar_2015) AS to_mar_2015, SUM(to_apr_2015) AS to_apr_2015, SUM(to_may_2015) AS to_may_2015, SUM(to_jun_2015) AS to_jun_2015, SUM(to_jul_2015) AS to_jul_2015, SUM(to_aug_2015) AS to_aug_2015, SUM(to_sep_2015) AS to_sep_2015, SUM(to_oct_2015) AS to_oct_2015, SUM(to_nov_2015) AS to_nov_2015, SUM(to_dec_2015) AS to_dec_2015 FROM ( SELECT * FROM get_all_rel )p GROUP BY account"
    )
  #showDF(join_query_get_bef16_date,50)
  
  # aggregate data for 2016 based upon account & fiscaldate
  join_query_get_2016_data_outstanding <-
    sql(
      "SELECT account , SUM(to_jan_2016) AS to_jan_2016, SUM(to_feb_2016) AS to_feb_2016, SUM(to_mar_2016) AS to_mar_2016, SUM(to_apr_2016) AS to_apr_2016, SUM(to_may_2016) AS to_may_2016, SUM(to_jun_2016) AS to_jun_2016, SUM(to_jul_2016) AS to_jul_2016, SUM(to_aug_2016) AS to_aug_2016, SUM(to_sep_2016) AS to_sep_2016, SUM(to_oct_2016) AS to_oct_2016, SUM(to_nov_2016) AS to_nov_2016 FROM ( SELECT * FROM get_all_rel )p GROUP BY account"
    )
  #showDF(join_query_get_2016_data,50)
  
  #new_comb_quer <- join(join_query_get_bef16_data_outstanding, join_query_get_2016_data_outstanding, join_query_get_bef16_data$account == join_query_get_2016_data$account)
  new_comb_quer <-
    merge(join_query_get_bef16_data_outstanding,
          join_query_get_2016_data_outstanding)
  #showDF(new_comb_quer,50)
  #printSchema(new_comb_quer)
  
  createOrReplaceTempView(new_comb_quer, "total_aggregated_data_outstanding")
  
  
  
  view_customer_outstanding <-
    sql("SELECT account_x as account,* from total_aggregated_data_outstanding")
  
  #  showDF(view_customer_outstanding,2)
  rslt_write_master <-
    fnWriteJDBC(
      view_customer_outstanding,
      vHost = vWSBHost,
      vPort = vWSBport,
      vDBName = vWSBName,
      vTableName = "view_customer_outstanding",
      vUserName = vWSBusername,
      vPassword = vWSBpassword,
      vSource = vWSBsource,
      vMode = "overwrite"
    )
  
}
#create_view_customer_outstanding()



-------------------------------------


