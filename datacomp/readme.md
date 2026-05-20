# Data Comparision Tool

### Description : Script to validate records in two dataframe/tables

Purpose: Compare two dataframes/tables for exactness

This script has following functions:
The script compare `--base_data` with `--comp_data` and produces reports

#### Sample Configurations.
Your two input table configuration should be passed in json like below to both `--base_data` and `--comp_data`

```
{"table":"<name of the table>","unique_keys":["key1","key2"],"filter":"column1 =='column_value'","data_store":"redshift/s3","header" : "true/false","columns":["col1","col2"]}
Breakdown of above Keys :
"table" :  Name of your table along with domain. Ex : "db.table"
"unique_keys" : Comma separated Column name(s) on which table is unique on as a list. Ex: ["col1","col2"]
"data_store" : Default is "s3". Place where your data is stored. Supported store is S3,S3-Athena,Redshift.Accepted values : "s3" or "redshift". Ex : "redshift"
"filter" : [OPTIONAL] SQL Filter to apply on your table if any. Ex: "col1 == <filter>"
"header" : [OPTIONAL] Default is "true". Whether your file has header row ("true" or "false"). Its important to pass "false" as value if no header.
          If "false" you can specify the header in "columns" key. 
          If header is set to false and no "column" key is passed then code tries to copy header from the base table. 
          For redshift tables this flag is not required. "header" is always true. 
          
"columns" : [OPTIONAL] column names present in the table.
"format"  : [OPTIONAL] Deafult is "csv". Supports "parquet".
```

Example configuration :

```
--base_data :  {"table":"db.table1","unique_keys":["id"],"filter":"code=='IO'","data_store":"redshift","header" : "true","columns":["id" ,"description" ,"reference" ,"code"]}
--comp_data :  {"table":"db.table2","unique_keys":["id"],"filter":"code=='IP'"}

--mismatch_sample : 100 (Maximum mismatched records/column to capture. Pass None if you want to pass all records.)
```
#### How to run ?
Update the arguments, Grant access to domain/dataset, Run the glue Job.
