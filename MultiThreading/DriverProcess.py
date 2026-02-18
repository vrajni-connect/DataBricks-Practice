# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Multi-threaded Architecture
# MAGIC
# MAGIC ![Description](https://adb-6681126015822126.6.azuredatabricks.net/files/IFSMultiThreading.png)
# MAGIC
# MAGIC # Summary
# MAGIC This code asynchronously runs multiple instances of a specified Databricks notebook in parallel, each with different parameters. It uses Python's concurrent.futures.ThreadPoolExecutor to manage parallel execution. The parameters are passed to the notebooks as a dictionary, allowing each notebook instance to receive its specific input values.
# MAGIC
# MAGIC # Code Integration and Execution
# MAGIC Ensure that the code is executed in a Databricks environment where dbutils is available. The dbutils.notebook.run function is specific to Databricks and is used to execute notebooks with parameters.
# MAGIC
# MAGIC By following Below steps, you can efficiently manage and run multiple notebook executions in parallel, making your workflow more scalable and efficient.

# COMMAND ----------

# MAGIC %md
# MAGIC You want to execute a notebook in parallel with different sets of parameters and insert rows into a Delta table in Databricks. Here’s how you can set this up:
# MAGIC
# MAGIC Define the child notebook to handle the parameters and insert data into the Delta table.
# MAGIC
# MAGIC Set up the main notebook to execute the child notebook with different parameter sets concurrently.
# MAGIC
# MAGIC - Step 1: Child Notebook
# MAGIC Create a notebook named ChildProcess (e.g., /Workspace/Users/rajnikant.vanpratiwar@citiustech.com/MultiThreading/ChildProcess) that accepts parameters and inserts data into a Delta table.
# MAGIC # Child Notebook:
# MAGIC
# MAGIC - Widgets: Used to create inputs for name, age, city, and job.
# MAGIC - Parameters: Retrieved using dbutils.widgets.get.
# MAGIC - DataFrame: Created with the provided parameters.
# MAGIC - Delta Table: DataFrame written to a Delta table in append mode.
# MAGIC
# MAGIC - Step 2: Main Notebook
# MAGIC
# MAGIC Set up the main notebook to execute the child notebook with different parameter sets concurrently.
# MAGIC
# MAGIC
# MAGIC # Main Notebook:
# MAGIC
# MAGIC - Function run_notebook: Calls the child notebook with the provided parameters.
# MAGIC - Parameter Sets: Defined as a list of tuples, each containing parameters for a separate execution.
# MAGIC - ThreadPoolExecutor: Used to run the run_notebook function in parallel for each set of parameters.

# COMMAND ----------

# DBTITLE 1,Running a Notebook with Parameters in Databricks
# dbutils.notebook.run("/Workspace/Users/rajnikant.vanpratiwar@citiustech.com/MultiThreading/ChildProcess", 60 ,{"name":"RajKumar", "age":"50"})

# COMMAND ----------

# Parameters = [{"name": "Nick", "age": "40"}, {"name": "John", "age": "40"}, {"name": "Tark", "age": "40"}, {"name": "Madd", "age": "40"}]
# print(Parameters)

# COMMAND ----------

# MAGIC %md
# MAGIC # Build logic to prepare set of paramters for parallel execution
# MAGIC Prepare logic to get all set of parametrs enclosed within LIST Object, for example below we have created 4 set of parameters which will be multi processed. Each worker will execute one program with one set of parameters and output will be written in Delta table 
# MAGIC
# MAGIC Parameters is a list of tuples, where each tuple contains a name and an age. These tuples represent the input parameters for the notebooks to be run.

# COMMAND ----------

Parameters = [("Nick", 40), ("Raj", 40), ("Vikas", 40), ("Sudhir", 40)]

# COMMAND ----------

# MAGIC %md
# MAGIC # How Driver process executes threads in parallel
# MAGIC - The function **`run_notebook`** is defined to take a single argument params, which is a tuple containing name and age.
# MAGIC - Inside the function, the tuple is unpacked into name and age variables.
# MAGIC - **dbutils.notebook.run** is a Databricks utility function that runs a specified notebook and optionally passes parameters to it.
# MAGIC  - The first argument is the path to the notebook.
# MAGIC  - The second argument is the timeout in seconds, set here to 300 seconds.
# MAGIC  - The third argument is a dictionary containing the parameters to pass to the notebook, with name and age converted to strings.
# MAGIC
# MAGIC -  **`max_workers`** specifies the maximum number of threads that can be used to execute the function in parallel. Here, it is set to 2.
# MAGIC
# MAGIC -  `ThreadPoolExecutor` is used to manage a pool of threads. It is initialized with max_workers specifying the maximum number of threads.
# MAGIC - The executor.map method schedules the run_notebook function to be called with each tuple from the Parameters list. It returns an iterator over the results.
# MAGIC - list(executor.map(run_notebook, Parameters)) converts the iterator to a list and stores the results.
# MAGIC
# MAGIC - The for loop iterates over the results and prints them.

# COMMAND ----------

import concurrent.futures

def run_notebook(params):
    name, age = params
    dbutils.notebook.run("/Workspace/Users/rajnikant.vanpratiwar@citiustech.com/MultiThreading/ChildProcess",300, {"name": name, "age": str(age)})

max_workers = 4

# Execute notebooks in parallel
with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
    # print(executor.map(run_notebook, Parameters))
    results = list(executor.map(run_notebook, Parameters))
    for result in results:
        print(result)
