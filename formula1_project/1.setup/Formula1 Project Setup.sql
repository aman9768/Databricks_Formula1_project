-- Databricks notebook source
-- MAGIC
-- MAGIC %fs ls 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/landing'

-- COMMAND ----------

    
CREATE EXTERNAL LOCATION IF NOT EXISTS databricks_course_ext_dl_formula1
URL 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL `databricks-course-ac`)
COMMENT 'EXternal Location for the formula1 project'

-- COMMAND ----------

    
CREATE EXTERNAL LOCATION IF NOT EXISTS databricks_course_ext_dl_formula1
URL 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/landing'
WITH (STORAGE CREDENTIAL `databricks-course-ac`)
COMMENT 'EXternal Location for the formula1 project'

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC creating catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS formula1
MANAGED LOCATION 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/'
COMMENT "this is main catalog for formula1 project"

-- COMMAND ----------

-- MAGIC %md
-- MAGIC creating schemas

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS formula1.landing;
CREATE SCHEMA IF NOT EXISTS formula1.bronze
  MANAGED LOCATION 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/bronze';
CREATE SCHEMA IF NOT EXISTS formula1.silver
  MANAGED LOCATION 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/silver';
CREATE SCHEMA IF NOT EXISTS formula1.gold
  MANAGED LOCATION 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/gold';

-- COMMAND ----------

select current_catalog()

-- COMMAND ----------

show schemas

-- COMMAND ----------

USE CATALOG formula1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Create volume

-- COMMAND ----------

select current_schema()

-- COMMAND ----------

show schemas

-- COMMAND ----------

CREATE EXTERNAL VOLUME  formula1.landing.files
LOCATION 'abfss://formula1@databricksexternalloc.dfs.core.windows.net/landing'

-- COMMAND ----------

-- MAGIC %fs ls /Volumes/formula1/landing/files

-- COMMAND ----------

drop catalog if exists formula1 cascade