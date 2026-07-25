-- Databricks notebook source
-- 1. Grant access to the Catalog
GRANT USE CATALOG ON CATALOG `dentsu_case_study` TO `121a24a9-ab63-4af0-887a-38d163421507`;

-- COMMAND ----------

-- 2. Grant access to use the schemas inside the catalog
GRANT USE SCHEMA ON SCHEMA `dentsu_case_study`.`bronze` TO `121a24a9-ab63-4af0-887a-38d163421507`;
GRANT USE SCHEMA ON SCHEMA `dentsu_case_study`.`silver` TO `121a24a9-ab63-4af0-887a-38d163421507`;
GRANT USE SCHEMA ON SCHEMA `dentsu_case_study`.`gold` TO `121a24a9-ab63-4af0-887a-38d163421507`;

-- COMMAND ----------

-- 3. Grant permission to create and modify tables within those schemas
GRANT CREATE TABLE, MODIFY, SELECT ON SCHEMA `dentsu_case_study`.`bronze` TO `121a24a9-ab63-4af0-887a-38d163421507`;
GRANT CREATE TABLE, MODIFY, SELECT ON SCHEMA `dentsu_case_study`.`silver` TO `121a24a9-ab63-4af0-887a-38d163421507`;
GRANT CREATE TABLE, MODIFY, SELECT ON SCHEMA `dentsu_case_study`.`gold` TO `121a24a9-ab63-4af0-887a-38d163421507`;

-- COMMAND ----------

-- Grant your user account the ability to query all current and future tables in the schema
GRANT SELECT ON SCHEMA `dentsu_case_study`.`gold` TO `iqbaltanzeel1997@gmail.com`;
GRANT SELECT ON SCHEMA `dentsu_case_study`.`silver` TO `iqbaltanzeel1997@gmail.com`;
GRANT SELECT ON SCHEMA `dentsu_case_study`.`bronze` TO `iqbaltanzeel1997@gmail.com`;

-- COMMAND ----------

-- Grant your user account the ability to modify all current and future tables in the schema
GRANT MODIFY ON SCHEMA `dentsu_case_study`.`gold` TO `iqbaltanzeel1997@gmail.com`;
GRANT MODIFY ON SCHEMA `dentsu_case_study`.`silver` TO `iqbaltanzeel1997@gmail.com`;
GRANT MODIFY ON SCHEMA `dentsu_case_study`.`bronze` TO `iqbaltanzeel1997@gmail.com`;