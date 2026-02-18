// Databricks notebook source
package com.coe.hiveload

import org.apache.spark.SparkContext._
import org.apache.spark.SparkContext
import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.hive._
import org.apache.spark.sql.hive.HiveContext
import java.io.IOException
import scala.io.Source
import org.apache.spark.sql.functions._
import org.joda.time.DateTime
import scala.concurrent.{ Await, ExecutionContext, Future }
import scala.concurrent.duration.{ Duration, MINUTES }
import scala.concurrent.ExecutionContext.Implicits.global
import java.util.concurrent.Executors

object SparkJsonLoad {

  // Setting configuration details
  val conf = new SparkConf().setAppName("Load_NavigatorLogs_to_Hive")
  val sc = new SparkContext(conf)
  val sqlContext = new SQLContext(sc)
  val hiveContext = new HiveContext(sc)
  hiveContext.setConf("hive.exec.dynamic.partition", "true")
  hiveContext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
  hiveContext.setConf("hive.merge.mapredfiles", "true")

  import hiveContext.implicits._

  var date = java.time.LocalDate.now
  val date_string = date.toString()

  def Load_to_nav_logs(JsonFile: String): Unit = {

    println("<------ Running SparkScala Job - to Load Hive table nav_logs ---->")
    println("**InputFilePath-Json1** :" + JsonFile)

    val SingleLine_Json = sc.wholeTextFiles(JsonFile).map(col => col._2.replace("\n", "").trim)
    val SingleLine_DF = hiveContext.read.json(SingleLine_Json)
    SingleLine_DF.printSchema()
    val ServiceName_fromDF = SingleLine_DF.select(col("Service Name")).first().getString(0)
    println("Identification of file: " +ServiceName_fromDF)
        
    ServiceName_fromDF match {
      case msg if msg.startsWith("HDFS") => {
        //val FinalNewDF = SingleLine_DF.selectExpr("timestamp", "service", "username", "ipAddress", "command", "resource", "allowed", "serviceValues.dest", "serviceValues.delegation_token_id", "serviceValues.permissions", "serviceValues.src", s"'$date_string' as date")
        val FinalNewDF = SingleLine_DF.selectExpr("Timestamp", "'Service Name'", "Username", "'IP Address'", "Operation", "Resource", "Allowed", "Destination", "'Delegation Token ID'", "Permissions", "Source", s"'$date_string' as date")
        FinalNewDF.show(10)
        FinalNewDF.write.mode(SaveMode.Append).partitionBy("date").saveAsTable("dl_wml_raw.hdfs_nav_logs")
        println("HDFS File loaded into hdfs_nav_logs table")
      }
      case msg if msg.startsWith("HBASE") => {
        //val FinalNewDF = SingleLine_DF.selectExpr("timestamp", "service", "username", "ipAddress", "command", "resource", "allowed", "serviceValues.dest", "serviceValues.delegation_token_id", "serviceValues.permissions", "serviceValues.src", s"'$date_string' as date")
        val FinalNewDF = SingleLine_DF.selectExpr("Timestamp", "'Service Name'", "Username", "Impersonator", "'IP Address'", "Operation", "Resource", "Allowed", "Family", "'Table Name'", "Qualifier", s"'$date_string' as date")
        FinalNewDF.show(10)
        FinalNewDF.write.mode(SaveMode.Append).partitionBy("date").saveAsTable("dl_wml_raw.hbase_nav_logs")
        println("HBASE File loaded into hbase_nav_logs table")
      }
      case msg if msg.startsWith("HIVE") => {
        //val FinalNewDF = SingleLine_DF.selectExpr("timestamp", "service", "username", "ipAddress", "command", "resource", "allowed", "serviceValues.dest", "serviceValues.delegation_token_id", "serviceValues.permissions", "serviceValues.src", s"'$date_string' as date")
        val FinalNewDF = SingleLine_DF.selectExpr("Timestamp", "'Service Name'", "Username", "'IP Address'", "Operation", "Resource", "'Operation Text'", "Allowed", "object_type", "'Database Name'", "operation_text","resource_path","table_name", s"'$date_string' as date")
        FinalNewDF.show(10)
        FinalNewDF.write.mode(SaveMode.Append).partitionBy("date").saveAsTable("dl_wml_raw.hive_nav_logs")
        println("HIVE File loaded into hive_nav_logs table")
      }
      case msg if msg.startsWith("IMPALA") => {
        //val FinalNewDF = SingleLine_DF.selectExpr("timestamp", "service", "username", "ipAddress", "command", "resource", "allowed", "serviceValues.dest", "serviceValues.delegation_token_id", "serviceValues.permissions", "serviceValues.src", s"'$date_string' as date")
        val FinalNewDF = SingleLine_DF.selectExpr("Timestamp", "'Service Name'", "Username", "'IP Address'", "Operation", "Resource", "'Operation Text'", "Allowed", "object_type", "'Database Name'", "'Session ID'","operation_text","Status","Privilege","table_name","'Query ID'", s"'$date_string' as date")
        FinalNewDF.show(10)
        FinalNewDF.write.mode(SaveMode.Append).partitionBy("date").saveAsTable("dl_wml_raw.impala_nav_logs")
        println("IMPALA File loaded into impala_nav_logs table")
      }
      case _ => println("Please input valid file of either HDFS,Hbase,Hive or Impala for Load")
    }
    
   }
  
  def main(args: Array[String]) {

    var inputpath = args(0)
    println("args(0) :"+ args(0))
    println("args(1) :"+ args(1))
    println("args(2) :"+ args(2))
    println("args(3) :"+ args(3))
    Load_to_nav_logs(args(0))
    Load_to_nav_logs(args(1))
    Load_to_nav_logs(args(2))
    Load_to_nav_logs(args(3))
  }
}

// COMMAND ----------

Checking space on perticular edgenode
du -hs * | sort -h

CUrrent timestamp issues in HIve
Fix: Use below statement instead of using select Current_timestamp();
select from_unixtime(unix_timestamp(),'yyyy-mm-dd hh:mm:ss.sss')

Solution to Heap issue- GC overhead limit exceeded

Pathname='beeline_connect –silent -e " show create dbnae.tblname" | grep ${clustername}'
HDP_FILE_SZ0=`hdfs dfs -du -h -s ${Pathname} | awk '{print $1}'`

• Script to be changed for dynamic memory allocation, Please find source code below. Suggested memory allocation is 3 times the size of file & Heap should be 75% of allocated memory.

Please confirm hadoop file path in prod environment and make use of it, below path is from DEV environment.

HDP_FILE_SZ0=`hdfs dfs -du -h -s /path of hive table(input file) | awk '{print $1}'`
a=$(expr 1024 \* 3)
b=0.75;x=-Xmx;y=m;
DYN_SIZE=$(echo "${HDP_FILE_SZ0}*${a}" |bc)
DYN_HEAP_SIZE=$(echo "${DYN_SIZE}*${b}" |bc)
DYN_SIZE_FIN=`echo ${DYN_SIZE%.*}`
DYN_HEAP_SIZE_FIN=`echo ${DYN_HEAP_SIZE%.*}`
HEAP_VAR=$x$DYN_HEAP_SIZE_FIN$y

Please replace existing beeline_connect statement with below one.

$beeline_connect --hiveconf mapreduce.map.memory.mb=${DYN_SIZE_FIN} --hiveconf mapreduce.map.java.opts=${HEAP_VAR} -f ${PARSE_FILE} >> ${LOG_FILE} 2>&1

• Please remove map-memory and heap parameters from both HQL Files as we are passing it in beeline_connect.
set mapreduce.map.memory.mb=5120;
set mapreduce.map.java.opts=-Xmx4096m;

===========================================================================================================================================
41      lftp -u dbWhous,house wmftp.ms.com -e "set ftp:ssl-auth TLS;set ftp:ssl-force true;set ftp:ssl-protect-data true;cd ..;get -a 'Mainframe TWS FIle';bye;" ;
44      sed -i 's/ *$//' OPR1.MORGAN.SCRIPT.LIST
45      head -2 MainframeTws File
46      grep "WorkstationId" MainframeTWS File >> B001.txt
47      grep "WorkstationId" MainframeTWS FIle >> P001.txt
48      echo | mailx -s "TWS" -a B001.txt -a P001.txt mailid

=========================================================================================================================================


