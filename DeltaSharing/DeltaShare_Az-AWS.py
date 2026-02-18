# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Sharing POC Documentation
# MAGIC This POC demonstrates how to set up Delta Sharing on Databricks by creating a share, granting access to a recipient, and retrieving the activation link. The process allows external systems to access specific Delta tables via the Delta Sharing protocol.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Set environment variables
# MAGIC SET RECIPIENT_NAME = 'Geisinger_DB';
# MAGIC SET SHARE_NAME = 'Geisinger_DB_Share';
# MAGIC SET TABLE_NAME = 'pai_dev.bronze.allergies'; -- Replace with your table
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Purpose: Create a Delta Sharing recipient.
# MAGIC
# MAGIC RECIPIENT_NAME: Name of the Delta Sharing recipient (external system consuming the data).
# MAGIC SHARE_NAME: Name of the Delta Share (a logical grouping of shared data).
# MAGIC TABLE_NAME: Fully qualified name of the Delta table to be shared.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create a Delta Sharing recipient
# MAGIC CREATE RECIPIENT `Geisinger_DB` COMMENT 'Recipient for Delta Sharing PoC';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Purpose: Create a Delta Share.
# MAGIC
# MAGIC A share is a collection of Delta tables that can be shared with external recipients.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create a share
# MAGIC CREATE SHARE `Geisinger_DB_Share` COMMENT 'Delta Sharing PoC Share';
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### To share tables Go to Delta Share UI and browse thru the share you created above. and Add assets from catalog

# COMMAND ----------

# MAGIC %md
# MAGIC Grant access to the recipient for the share.
# MAGIC GRANT SELECT: Allows the recipient to query the shared tables.
# MAGIC Associates the recipient (Geisinger_DB) with the share (Geisinger_DB_Share).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Grant SELECT access to the recipient for the share
# MAGIC GRANT SELECT ON SHARE `Geisinger_DB_Share`
# MAGIC TO RECIPIENT `Geisinger_DB`;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Purpose: Get the activation link for the recipient.
# MAGIC
# MAGIC The activation link is used by the external system to connect to the shared data.
# MAGIC Usage:
# MAGIC
# MAGIC Copy the activation link from the output and share it with the recipient.
# MAGIC The recipient can use this link to configure access to the shared data.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Describe the recipient to get the activation link
# MAGIC DESCRIBE RECIPIENT `Geisinger_DB`;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Share above activation_link to recipient who want to access delta tables that you will share from this workspace.
# MAGIC
# MAGIC Follow thru following screenshots for your reference

# COMMAND ----------

# MAGIC %md
# MAGIC ### In Target Workspace, you can see below UI where you need to import config file generated via Activation link
# MAGIC ![Description](https://adb-6681126015822126.6.azuredatabricks.net/files/ImportProvider.png)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Catalog to access Delta tables shared from provider
# MAGIC ![Description](https://adb-6681126015822126.6.azuredatabricks.net/files/createCatalog.png)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Browse and access delta tables under frompdm_poc_db_ws catalog
# MAGIC ![Description](https://adb-6681126015822126.6.azuredatabricks.net/files/AccessDeltaTables.png)
