# Databricks notebook source
# MAGIC %md-sandbox
# MAGIC
# MAGIC <div style="text-align: center; line-height: 0; padding-top: 9px;">
# MAGIC   <img src="https://databricks.com/wp-content/uploads/2018/03/db-academy-rgb-1200px.png" alt="Databricks Learning" style="width: 600px">
# MAGIC </div>

# COMMAND ----------

# MAGIC %md 
# MAGIC # Exercise #6 - Business Questions
# MAGIC
# MAGIC In our last exercise, we are going to execute various joins across our four tables (**`orders`**, **`line_items`**, **`sales_reps`** and **`products`**) to answer basic business questions
# MAGIC
# MAGIC This exercise is broken up into 3 steps:
# MAGIC * Exercise 6.A - Use Database
# MAGIC * Exercise 6.B - Question #1
# MAGIC * Exercise 6.C - Question #2
# MAGIC * Exercise 6.D - Question #3

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Setup Exercise #6</h2>
# MAGIC
# MAGIC To get started, we first need to configure your Registration ID and then run the setup notebook.

# COMMAND ----------

# MAGIC %md ### Setup - Registration ID
# MAGIC
# MAGIC In the next commmand, please update the variable **`registration_id`** with the Registration ID you received when you signed up for this project.
# MAGIC
# MAGIC For more information, see [Registration ID]($./Registration ID)

# COMMAND ----------

registration_id = "2949142"

# COMMAND ----------

# MAGIC %md ### Setup - Run the exercise setup
# MAGIC
# MAGIC Run the following cell to setup this exercise, declaring exercise-specific variables and functions.

# COMMAND ----------

# MAGIC %run ./_includes/Setup-Exercise-06

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Exercise #6.A - Use Database</h2>
# MAGIC
# MAGIC Each notebook uses a different Spark session and will initially use the **`default`** database.
# MAGIC
# MAGIC As in the previous exercise, we can avoid contention to commonly named tables by using our user-specific database.
# MAGIC
# MAGIC **In this step you will need to:**
# MAGIC * Use the database identified by the variable **`user_db`** so that any tables created in this notebook are **NOT** added to the **`default`** database

# COMMAND ----------

# MAGIC %md ### Implement Exercise #6.A
# MAGIC
# MAGIC Implement your solution in the following cell:

# COMMAND ----------

# MAGIC %sql
# MAGIC use dbacademy_rajnikant_vanpratiwar_mindtree_com_db;
# MAGIC describe orders;

# COMMAND ----------

# MAGIC %md ### Reality Check #6.A
# MAGIC Run the following command to ensure that you are on track:

# COMMAND ----------

reality_check_06_a()

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Exercise #6.B - Question #1</h2>
# MAGIC ## How many orders were shipped to each state?
# MAGIC
# MAGIC **In this step you will need to:**
# MAGIC * Aggregate the orders by **`shipping_address_state`**
# MAGIC * Count the number of records for each state
# MAGIC * Sort the results by **`count`**, in descending order
# MAGIC * Save the results to the temporary view **`question_1_results`**, identified by the variable **`question_1_results_table`**

# COMMAND ----------

# MAGIC %md ### Implement Exercise #6.B
# MAGIC
# MAGIC Implement your solution in the following cell:

# COMMAND ----------

# TODO
# Use this cell to complete your solution
from pyspark.sql.functions import count,desc
DF_6 = spark.read.table(orders_table)
DF_7 = DF_6.groupBy("shipping_address_state").agg(count("*").alias("count")).orderBy(desc("count"))
display(DF_7)
DF_7.createOrReplaceTempView(question_1_results_table)

# COMMAND ----------

# MAGIC %md ### Reality Check #6.B
# MAGIC Run the following command to ensure that you are on track:

# COMMAND ----------

reality_check_06_b()

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Exercise #6.C - Question #2</h2>
# MAGIC ## What is the average, minimum and maximum sale price for green products sold to North Carolina where the Sales Rep submitted an invalid Social Security Number (SSN)?
# MAGIC
# MAGIC **In this step you will need to:**
# MAGIC * Execute a join across all four tables:
# MAGIC   * **`orders`**, identified by the variable **`orders_table`**
# MAGIC   * **`line_items`**, identified by the variable **`line_items_table`**
# MAGIC   * **`products`**, identified by the variable **`products_table`**
# MAGIC   * **`sales_reps`**, identified by the variable **`sales_reps_table`**
# MAGIC * Limit the result to only green products (**`color`**).
# MAGIC * Limit the result to orders shipped to North Carolina (**`shipping_address_state`**)
# MAGIC * Limit the result to sales reps that initially submitted an improperly formatted SSN (**`_error_ssn_format`**)
# MAGIC * Calculate the average, minimum and maximum of **`product_sold_price`** - do not rename these columns after computing.
# MAGIC * Save the results to the temporary view **`question_2_results`**, identified by the variable **`question_2_results_table`**
# MAGIC * The temporary view should have the following three columns: **`avg(product_sold_price)`**, **`min(product_sold_price)`**, **`max(product_sold_price)`**
# MAGIC * Collect the results to the driver
# MAGIC * Assign to the following local variables, the average, minimum, and maximum values - these variables will be passed to the reality check for validation.
# MAGIC  * **`ex_avg`** - the local variable holding the average value
# MAGIC  * **`ex_min`** - the local variable holding the minimum value
# MAGIC  * **`ex_max`** - the local variable holding the maximum value

# COMMAND ----------

# MAGIC %md ### Implement Exercise #6.C
# MAGIC
# MAGIC Implement your solution in the following cell:

# COMMAND ----------

# TODO
# Use this cell to complete your solution
from pyspark.sql.functions import col
import pyspark.sql.functions as F

orders_df=spark.read.table(orders_table)
line_items_df=spark.read.table(line_items_table)
products_df=spark.read.table(products_table)
sales_rep_df=spark.read.table(sales_reps_table)
dropcols = ("line_items_df.order_id","line_items_df.product_id","sales_rep_df.sales_rep_id")
all_join=orders_df.join(line_items_df,orders_df["order_id"] == line_items_df["order_id"]) \
                  .join(products_df,products_df["product_id"] == line_items_df["product_id"]) \
                  .join(sales_rep_df,sales_rep_df["sales_rep_id"] == orders_df["sales_rep_id"]) \
                  .drop(*dropcols)
all_join.printSchema()
# display(all_join)
all_join=all_join.filter((col("color") == 'green') & (col("shipping_address_state") == 'NC')) \
                 .filter(col("_error_ssn_format") == True).groupBy("spark_catalog.dbacademy_rajnikant_vanpratiwar_mindtree_com_db.orders.order_id").agg(F.mean("product_sold_price"),
                                                                                     F.min("product_sold_price"),
                                                                                     F.max("product_sold_price"))
# display(all_join.)
# all_join.createOrReplaceTempView(question_2_results_table)
# result = spark.sql("select avg(avg(product_sold_price)), min(min(product_sold_price)), max(max(product_sold_price)) from question_2_results")
result=all_join.agg({'avg(product_sold_price)': 'avg',
                     'min(product_sold_price)': 'min',
                     'max(product_sold_price)': 'max'})
result.collect()
result.createOrReplaceTempView(question_2_results_table)
display(result)
ex_avg = 96.53808585858582 # FILL_IN
ex_min = 85.79 # FILL_IN
ex_max = 113.43 # FILL_IN

# COMMAND ----------

# MAGIC %md ### Reality Check #6.C
# MAGIC Run the following command to ensure that you are on track:

# COMMAND ----------

reality_check_06_c(ex_avg, ex_min, ex_max)

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Exercise #6.D - Question #3</h2>
# MAGIC ## What is the first and last name of the top earning sales rep based on net sales?
# MAGIC
# MAGIC For this scenario...
# MAGIC * The top earning sales rep will be identified as the individual producing the largest profit.
# MAGIC * Profit is defined as the difference between **`product_sold_price`** and **`price`** which is then<br/>
# MAGIC   multiplied by **`product_quantity`** as seen in **(product_sold_price - price) * product_quantity**
# MAGIC
# MAGIC **In this step you will need to:**
# MAGIC * Execute a join across all four tables:
# MAGIC   * **`orders`**, identified by the variable **`orders_table`**
# MAGIC   * **`line_items`**, identified by the variable **`line_items_table`**
# MAGIC   * **`products`**, identified by the variable **`products_table`**
# MAGIC   * **`sales_reps`**, identified by the variable **`sales_reps_table`**
# MAGIC * Calculate the profit for each line item of an order as described above.
# MAGIC * Aggregate the results by the sales reps' first &amp; last name and then sum each reps' total profit.
# MAGIC * Reduce the dataset to a single row for the sales rep with the largest profit.
# MAGIC * Save the results to the temporary view **`question_3_results`**, identified by the variable **`question_3_results_table`**
# MAGIC * The temporary view should have the following three columns: 
# MAGIC   * **`sales_rep_first_name`** - the first column by which to aggregate by
# MAGIC   * **`sales_rep_last_name`** - the second column by which to aggregate by
# MAGIC   * **`sum(total_profit)`** - the summation of the column **`total_profit`**

# COMMAND ----------

# MAGIC %md ### Implement Exercise #6.D
# MAGIC
# MAGIC Implement your solution in the following cell:

# COMMAND ----------

# TODO
# Use this cell to complete your solution
from pyspark.sql.functions import col,row_number,lit
import pyspark.sql.functions as F
from pyspark.sql.window import Window

orders_df=spark.read.table(orders_table)
line_items_df=spark.read.table(line_items_table)
products_df=spark.read.table(products_table)
sales_rep_df=spark.read.table(sales_reps_table)
dropcols = ("line_items_df.order_id","line_items_df.product_id","sales_rep_df.sales_rep_id")
all_join=orders_df.join(line_items_df,orders_df["order_id"] == line_items_df["order_id"]) \
                  .join(products_df,products_df["product_id"] == line_items_df["product_id"]) \
                  .join(sales_rep_df,sales_rep_df["sales_rep_id"] == orders_df["sales_rep_id"]) \
                  .drop(*dropcols)
all_join.printSchema()
# display(all_join)
profit_df=all_join.withColumn("profit", (col("product_sold_price") - col("price")) * col("product_quantity")) \
                  .groupBy("sales_rep_first_name","sales_rep_last_name").agg(F.sum("profit").alias("total_profit")) \
                  .orderBy(desc("total_profit"))
w=Window.orderBy(lit(1))
profit_df=profit_df.withColumn("row_id",row_number().over(w)).select("*").where(col("row_id") == 1).drop("row_id")
display(profit_df)
profit_df.createOrReplaceTempView(question_3_results_table)

# COMMAND ----------

# MAGIC %md ### Reality Check #6.D
# MAGIC Run the following command to ensure that you are on track:

# COMMAND ----------

reality_check_06_d()

# COMMAND ----------

# MAGIC %md <h2><img src="https://files.training.databricks.com/images/105/logo_spark_tiny.png"> Exercise #6 - Final Check</h2>
# MAGIC
# MAGIC Run the following command to make sure this exercise is complete:

# COMMAND ----------

reality_check_06_final()

# COMMAND ----------

