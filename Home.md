
#############################################################################

# function to read txt/csv/paraquet/json and convert to spark dataframe
readFile<-function(vfilepath,vsource,vinferSchema="TRUE",vheader='true')
{
  
  Read_Status <- tryCatch(
    {
      df_read <- read.df(vfilepath, source=vsource,inferSchema=vinferSchema,header=vheader)
      return (df_read);
    }
    , warning = function(w) return ("Error(W) Occoured in readFile ")
    , error = function(e) return ("Error(E) Occoured in readFile ")
  ) 
 
}

## test
#p <-readFile("D:\\dum\\MOCK_DATA.csv",vsource= "com.databricks.spark.csv")
#p <-readFile("D:\\dum\\MOCK_DATA.json",vsource= "json")
#showDF(p)

#############################################################################

###Function to generate JDBC URL
getJdbcURL <-function(vhost,port,vdbName,vsource){
  
  Status <- tryCatch(
    {
      # generate JDBC URL
      jdbcurl <- paste("jdbc:",vsource,"://",vhost,":",port,"/",vdbName,"","?ssl=false",  sep="")
     # print(jdbcurl)
      return(jdbcurl);
      
    }
    , warning = function(w) return ("error occured in getJdbcURL")
    , error = function(e) return (paste("error occured in getJdbcURL",e))
    , finally = function(f) return ("success")
  ) 
  
}

#############################################################################

#### Function to read RDBMS via JDBC
readJDBC <-function(vhost="127.0.0.1",port="3306",vdbName, vtableName, vusername, vpassword, vsource="mysql"){  
  
  Status <- tryCatch(
    {
      jdbcurl <-	getJdbcURL(vhost,port,vdbName, vsource)
     print(jdbcurl)
      sdf <- read.jdbc(jdbcurl, vtableName, user = vusername, password = vpassword )
      
      return(sdf);
    }
    , warning = function(w) return ("error occured in readJDBC")
    , error = function(e) return ("error occured in readJDBC")
    , finally = function(f) return ("success")
  ) 
  
}

#res <-readJDBC(vdbName="test", vtableName="te", vusername="root", vpassword="")
#printSchema(res)
#############################################################################
###### Write Operations on RDBMS


writeJDBC <-function(vData,vhost="127.0.0.1",port="5432",vdbName, vtableName, vusername, vpassword, vsource="postgresql"){  
  
  Status <- tryCatch(
    {
      print(paste(vhost,port,vdbName, vsource))
      jdbcurl <-	getJdbcURL(vhost,port,vdbName, vsource)
      print(jdbcurl)
      sdf <- write.jdbc(vData,jdbcurl, vtableName, user = vusername, password = vpassword ,mode ="overwrite"  )
      return(sdf);
    }
    , warning = function(w) 
    { print(w) 
      return ("error occured in writeJDBC") 
      }
    , error = function(e) return (paste("error occured in writeJDBC"," ",e))
    , finally = function(f) return ("success")
  ) 
  
}

#print( writeJDBC(p,vdbName="test", vtableName="t222asdf", vusername="root", vpassword=""))
#############################################################################

# define  function to write txt/csv/paraquet/json and convert to spark dataframe
writeFile<-function(vdf,vfilepath,vsource="text", vheader="true")
{
  
  Read_Status <- tryCatch(
    {
      #DF <- read.df( path=vfilepath, source=vsource)
      result <- write.df(vdf, vfilepath, vsource, "overwrite")
      return (result);
    }
    , warning = function(w) return (paste("error occured in writeFile"," ",e))
    , error = function(e) return (paste("error occured in writeFile"," ",e))
  ) 
}

writeFile(res,"D:/abc.csv", vsource = "csv",vheader="true")
#saveDF(res, path="D:/dum/12321322222.csv", source = "csv",header="true")

#############################################################################

# define  function to read txt/csv/paraquet/json and convert to spark dataframe
readCSV<-function(vfilepath,vsource= "com.databricks.spark.csv")
{
  
  Read_Status <- tryCatch(
    {
      DF <- read.df( path=vfilepath, source=vsource,inferSchema="true",header="true")
      return (DF);
    }
    , warning = function(w) return (w)
    , error = function(e) return (e)
  ) 
}

#dg <-readCSV("D:/dum/MOCK_DATA.csv")
#printSchema(dg)
#showDF(dg)

#############################################################################
# define  function to read Excel and convert to spark dataframe
readExcel<-function(vfilepath,vsource= "com.crealytics.spark.excel")
{
  
  Read_Status <- tryCatch(
    {
      DF <- read.df( location=vfilepath, source=vsource,inferSchema="true",useHeader="true",treatEmptyValuesAsNulls="true",inferSheetSchema="true", addColorColumns="false")
      return (DF);
    }
    , warning = function(w) return (w)
    , error = function(e) return (e)
  ) 
}

 #dg <-readExcel("D:/dum/MOCK_DATA.xlsx")
 #showDF(dg)

##############################################################################


writeFileToDB <-function(vFilePath,vFileSource="com.databricks.spark.csv",vhost="127.0.0.1",port="3306",vdbName, vtableName, vusername, vpassword, vsource="mysql"){  
  
  Status <- tryCatch(
    {
      vdf <-readFile(vFilePath,vFileSource)
      result <- writeJDBC(vdf,vhost,port,vdbName, vtableName, vusername, vpassword, vsource)
      
      if_res<-ifelse(is.null(result), "success", "failed")
     }
    , warning = function(w) return (paste("error occured in writeFileToDB"," ",w))
    , error = function(e) return (paste("error occured in writeFileToDB"," ",e))
    , finally = function(f) return ("success")
  ) 
  
}

#res <-writeFileToDB(vFilePath="D:/dum/MOCK_DATA.csv",vhost="127.0.0.1",port="5432",vdbName="test", vtableName="tes022", vusername="postgres", vpassword="root", vsource="postgresql")
#res
##############################################################################
#############################################################################
# define  function to  compare schema and get non matching
find_NonMatchCount<-function(df1,df2)
{
  
  Read_Status <- tryCatch(
    {
      fnm_df_temp<- compareSchema(df1,df2)
      result_df <- filter(fnm_df_temp, "result !='Match'")
      count_df <- count(result_df)
      return (count_df);
    }
    , warning = function(w) return ("error occured in find_NonMatchCount")
    , error = function(e) return ("error occured in find_NonMatchCount")
  ) 
}

#############################################################################
# define  function to  compare schema and get non matching
find_NonMatching<-function(df1,df2)
{
  
  Read_Status <- tryCatch(
    {
      fnm_df_temp<- compareSchema(df1,df2)
      result_df <- filter(fnm_df_temp, "result !='Match'")
      return (result_df);
    }
    , warning = function(w) return ("error occured in find_NonMatching")
    , error = function(e) return ("error occured in find_NonMatching")
  ) 
}

#############################################################################
# define  function to read two sources and compare schema
compareSchema<-function(df1,df2)
{
  
  Read_Status <- tryCatch(
    {
      schema1 <-  structType(structField("colname1", "string"), structField("coltype1", "string"))
      names1 <- dtypes(df1)
      Cnames1 <- as.DataFrame(names1,schema1)
      
      schema2 <-  structType(structField("colname2", "string"), structField("coltype2", "string"))
      names2 <- dtypes(df2)
      Cnames2 <- as.DataFrame(names2,schema2)
      
      
      result_df_tmp <- join(Cnames1, Cnames2, Cnames1$colname1 == Cnames2$colname2, "fullouter")
      
      result_df <- selectExpr(result_df_tmp,"(case when colname1 is null then '[Not Found]' else colname1 end) as colname1","(case when coltype1 is null then '[--]' else coltype1 end) as coltype1","(case when colname2 is null then '[Not Found]' else colname2 end) as colname2","(case when coltype2 is null then '[--]' else coltype2 end) as coltype2","(case when colname1 is null then 'Missing' when colname2 is null then 'New' else 'Match' end) as result")
      
      return (result_df);
    }
    , warning = function(w) return ("error occured in compareSchema")
    , error = function(e) return ("error occured in compareSchema")
  ) 
}


##########################################################
#   function to  add monotonically_increasing_id
add_mono_inc_id<-function(df)
{
  
  Read_Status <- tryCatch(
    {
      newDF <- mutate(df, newCol = monotonically_increasing_id()+as.integer(1) )
      return (newDF);
    }
    , warning = function(w) return ("error occured in add_mono_inc_id")
    , error = function(e) return ("error occured in add_mono_inc_id")
  ) 
}




----------------

#############################################################################

sparkConnection <- function(vspark_path=(Sys.getenv("SPARK_HOME"))){
  # spark Connection
  # Set the system environment variables
  Status <- tryCatch(
    {
     
      Sys.setenv(SPARK_HOME=vspark_path)
      .libPaths(c(file.path(Sys.getenv("SPARK_HOME"), "R", "lib"), .libPaths()))
      library(SparkR, lib.loc = c(file.path(Sys.getenv("SPARK_HOME"), "R","lib")))
      vspark_session<-sparkR.session(master="local",
                                     sparkHome = vspark_path,
                                     sparkConfig = list(spark.sql.warehouse.dir="D:/Exp"),
                                     enableHiveSupport= FALSE )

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
     # return("success");	
      return(wd);	
      
    }
    , warning = function(w) return ("error occured in EnvSetup")
    , error = function(e) return (paste("error occured in EnvSetup",e))
    , finally = function(f) return ("success")
  ) 
  
}
sparkR.session.stop()
df_env <- EnvSetup(spark_path="D:\\spark-2.1.0\\",vsetupfilepath="D:\\SparkR_Final\\setup_ini.json")
 FilePathUpload <- paste(getwd(),"/Framework.R",sep="") 
source(FilePathUpload)
showDF()


-----


dg <-readCSV("D:/dum/TEST.csv")
showDF(dg)

#k <-withColumn(dg,'Full Name', concat(dg$first_name,dg$last_name)) # column
#k <-withColumn(dg,'Full Name', instr(dg$email,'@'))
#k <-withColumn(dg,'Full Name', substring_index(dg$email,'@',-1))

k <-withColumn(dg,'Full Name',  reverse(dg$stddev_pop))
 
createOrReplaceTempView(dg, "table")
 new_df <- sql("SELECT * FROM table")
 new_df <-sql("select  GROUP_CONCAT(stddev_pop) from table group by stddev_pop")
 sql("select collect_list(stddev_pop) from table ")

showDF(new_df,10)



#df <- sql("SELECT   _id,about,address,age,  balance,  company FROM json.`D:/dum/generated2.json`")
df <- sql("SELECT  friends FROM json.`D:/dum/generated2.json`")
showDF(df)



p <-take(dg, 10)
showDF(p,10)

---------------


#############################################################################
sparkConnection <- function(vspark_path = "D:\\spark-2.1.0\\") {
  # spark Connection
  # Set the system environment variables
  Status <- tryCatch({
  #Sys.setenv(JAVA_HOME="C:\\Program Files\\Java\\jdk1.8.0_121\\bin\\")
 # Sys.setenv(PATH = paste(Sys.getenv(c('PATH')), "C:\\Program Files\\Java\\jdk1.8.0_121\\bin\\", sep='=')) 
    Sys.setenv(SPARK_HOME = vspark_path)
    .libPaths(c(file.path(Sys.getenv("SPARK_HOME"), "R", "lib"), .libPaths()))
    library(SparkR)
    vspark_session <- sparkR.session()
    return(vspark_session)
    
    
  }
  , warning = function(w)
    return ("error occured")
  , error = function(e)
    return ("error occured")
  , finally = function(f)
    return ("success"))
  
}

##test
sparkConnection()
#############################################################################

# function to read txt/csv/paraquet/json and convert to spark dataframe
readFile <-
  function(vfilepath,
           vsource = "text",
           vinferSchema = "true",
           vheader = "true")
  {
    Read_Status <- tryCatch({
      DF <-
        read.df(
          path = vfilepath,
          source = vsource,
          inferSchema = vinferSchema,
          header = vheader
        )
      return (DF)
      
    }
    , warning = function(w)
      return (paste("Error(W) Occoured in readFile: ", w))
    , error = function(e)
      return (paste("Error Occoured in readFile: ", e)))
  }

## test
#p <-readFile("D:\\dum\\MOCK_DATA.csv",vsource= "com.databricks.spark.csv")
#p <-readFile("D:\\dum\\MOCK_DATA.json",vsource= "json")
#showDF(p)

#############################################################################

###Function to generate JDBC URL
getJdbcURL <- function(vhost, port, vdbName, vsource) {
  Status <- tryCatch({
    # generate JDBC URL
    jdbcurl <-
      paste("jdbc:",
            vsource,
            "://",
            vhost,
            ":",
            port,
            "/",
            vdbName,
            "",
            sep = "")
    # print(jdbcurl)
    return(jdbcurl)
    
    
  }
  , warning = function(w)
    return ("error occured in getJdbcURL")
  , error = function(e)
    return (paste("error occured in getJdbcURL", e))
  , finally = function(f)
    return ("success"))
  
}

#############################################################################

#### Function to read RDBMS via JDBC
readJDBC <-
  function(vhost = "127.0.0.1",
           port = "3306",
           vdbName,
           vtableName,
           vusername,
           vpassword,
           vsource = "mysql") {
    Status <- tryCatch({
      jdbcurl <-	getJdbcURL(vhost, port, vdbName, vsource)
      print(jdbcurl)
      sdf <-
        read.jdbc(jdbcurl, vtableName, user = vusername, password = vpassword)
      return(sdf)
      
    }
    , warning = function(w)
      return ("error occured in readJDBC")
    , error = function(e)
      return ("error occured in readJDBC")
    , finally = function(f)
      return ("success"))
    
  }

#res <-readJDBC(vdbName="test", vtableName="te", vusername="root", vpassword="")
#printSchema(res)
#############################################################################
###### Write Operations on RDBMS


writeJDBC <-
  function(vData,
           vhost = "127.0.0.1",
           port = "3306",
           vdbName,
           vtableName,
           vusername,
           vpassword,
           vsource = "mysql") {
    Status <- tryCatch({
      print(paste(vhost, port, vdbName, vsource))
      jdbcurl <-	getJdbcURL(vhost, port, vdbName, vsource)
      print(jdbcurl)
      sdf <-
        write.jdbc(vData,
                   jdbcurl,
                   vtableName,
                   user = vusername,
                   password = vpassword)
      return(sdf)
      
    }
    , warning = function(w)
      return ("error occured in writeJDBC")
    , error = function(e)
      return (paste("error occured in writeJDBC", " ", e))
    , finally = function(f)
      return ("success"))
    
  }

#print( writeJDBC(p,vdbName="test", vtableName="t222asdf", vusername="root", vpassword=""))
#############################################################################

# define  function to write txt/csv/paraquet/json and convert to spark dataframe
writeFile <- function(vdf,
                      vfilepath,
                      vsource = "text",
                      vheader = "true")
{
  Read_Status <- tryCatch({
    #DF <- read.df( path=vfilepath, source=vsource)
    write.df(vdf, vfilepath, vsource, "overwrite")
    return (DF)
    
  }
  , warning = function(w)
    return (NULL)
  , error = function(e)
    return (NULL))
}

#writeFile(res,"D:/dum/1232dfsf13.json", vsource = "csv",vheader="true")
#saveDF(res, path="D:/dum/12321322222.csv", source = "csv",header="true")

#############################################################################

# define  function to read txt/csv/paraquet/json and convert to spark dataframe
readCSV <- function(vfilepath, vsource = "com.databricks.spark.csv")
{
  Read_Status <- tryCatch({
    DF <-
      read.df(
        path = vfilepath,
        source = vsource,
        inferSchema = "true",
        header = "true"
      )
    return (DF)
    
  }
  , warning = function(w)
    return (w)
  , error = function(e)
    return (e))
}

#dg <-readCSV("D:/dum/MOCK_DATA.csv")
#printSchema(dg)
#showDF(dg)

#############################################################################
# define  function to read Excel and convert to spark dataframe
readExcel <- function(vfilepath, vsource = "com.crealytics.spark.excel")
{
  Read_Status <- tryCatch({
    DF <-
      read.df(
        location = vfilepath,
        source = vsource,
        inferSchema = "true",
        useHeader = "true",
        treatEmptyValuesAsNulls = "true",
        inferSheetSchema = "true",
        addColorColumns = "false"
      )
    return (DF)
    
  }
  , warning = function(w)
    return (w)
  , error = function(e)
    return (e))
}

#dg <-readExcel("D:/dum/MOCK_DATA.xlsx")
#showDF(dg)

##############################################################################


writeFileToDB <-
  function(vFilePath,
           vFileSource = "com.databricks.spark.csv",
           vhost = "127.0.0.1",
           port = "3306",
           vdbName,
           vtableName,
           vusername,
           vpassword,
           vsource = "mysql") {
    Status <- tryCatch({
      vdf <- readFile(vFilePath, vFileSource)
      result <-
        writeJDBC(vdf,
                  vhost,
                  port,
                  vdbName,
                  vtableName,
                  vusername,
                  vpassword,
                  vsource)
      if (is.null(result))
      {
        return("success")
        
      }
      else
      {
        return (paste("error occured in writeFileToDB -- ", result))
        
      }
    }
    , warning = function(w)
      return (paste("error occured in writeFileToDB", " ", w))
    , error = function(e)
      return (paste("error occured in writeFileToDB", " ", e))
    , finally = function(f)
      return ("success"))
    
  }

  res <-writeFileToDB(vFilePath="D:\\dum\\TEST.csv",vhost="127.0.0.1",port="5432",vdbName="test", vtableName="newtavle_feb9", vusername="postgres", vpassword="root", vsource="postgresql")
#res
##############################################################################
