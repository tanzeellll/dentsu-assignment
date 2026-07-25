-- 1. Create the Serverless SQL Database
CREATE DATABASE gold_db;

-- 2. Switch to the new database
USE gold_db;
GO

-- 3. Create the External Data Source
-- This points directly to your Gold container in ADLS Gen2
CREATE EXTERNAL DATA SOURCE adls_gold
WITH (
    LOCATION = 'https://adlsdentsudataengprod.dfs.core.windows.net/gold'
);
GO

SELECT * FROM sys.external_data_sources;