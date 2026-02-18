// Databricks notebook source
TABLE_PATH=`beeline_connect -e "show create table DBNAME.TBLNAME" | grep -A1 "LOCATION" | tail -1 | sed "s/|//g;s/ //g;s/'//g"`

HDP_FILE_SZ0=`hdfs dfs -du -h -s $TABLE_PATH | awk '{print $1}'`
a=$(expr 1024 \* 3)
b=0.75;x=-Xmx;y=m;
DYN_SIZE=$(echo "${HDP_FILE_SZ0}*${a}" |bc)
DYN_HEAP_SIZE=$(echo "${DYN_SIZE}*${b}" |bc)
DYN_SIZE_FIN=`echo ${DYN_SIZE%.*}`
DYN_HEAP_SIZE_FIN=`echo ${DYN_HEAP_SIZE%.*}`
HEAP_VAR=$x$DYN_HEAP_SIZE_FIN$y
beeline_connect --hiveconf mapreduce.map.memory.mb=${DYN_SIZE_FIN} --hiveconf mapreduce.map.java.opts=${HEAP_VAR} -f ${PARSE_FILE}


