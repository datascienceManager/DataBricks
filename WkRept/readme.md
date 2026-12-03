Checking why two tables looked unreferenced. It's likely my test's comment-stripping order, not the SQL.

`crna_tables.py` is ready. It reads every table the 80 SQL files use into Spark. I tested only the name matching, not the Spark reads, because there's no Spark here.

The name test ran against your 80 files. All 28 tables are referenced, and no other `schema.table` name is left unmapped. An earlier run of my test reported two missing tables, `DIM.target_base_ids_v2` and `DIM.INSIDERCRM_Events`. That came from my test stripping comments in the wrong order, not from the SQL. Both are used in file 04.

**What it does**
- It registers each table as a Spark temp view with a flat name: `DIM.Subscribers` becomes `dim_subscribers`, `[dbviews].[ViewerSessions]` becomes `dbviews_viewersessions`, and so on. This is how your sparklyr `sdf_register` works.
- Tables in `PARQUET` are read in place with `spark.read.parquet`. Your parquet is refreshed daily, so it's always current.
- Every other table is read from Synapse over JDBC and cached, which is fine for small tables.
- `rewrite_names(sql)` turns the SQL's table names into those view names, in any case and with or without brackets. The SQL converter I build next will call it.
- Personal columns (email, phone and similar) are never read. For JDBC tables the code first asks Synapse for the column list and leaves those out, so it doesn't run `select *` on them.
- Two tables are optional and skipped by default: `DIM.ViewerSessions` (file 45 only) and `Conviva.ViewerSessions` (file 20 only).

**Fill in three things before the first run**
1. The ViewerSessions parquet folder, in `PARQUET`. I only had the path for `DIM.Subscribers`. If you hold other tables as parquet, add them there too.
2. The secret scope name for the Synapse login.
3. The three key names for the URL, user and password inside that scope. Passwords stay out of the file.

**To run it in a notebook**
```
%run ./crna_tables
register_all(spark, dbutils)
summary(spark)
```
Send me the printed output, or any error. `summary` gives the rows and column count of every view. I'd also like each parquet table's `printSchema()`, because the SQL expects specific column names and types.

**Two things to know**

- **File 02 and a few others read `INFORMATION_SCHEMA` (Synapse's table and column catalogue).** The name rewrite doesn't cover that, so the converter has to handle those queries separately.

Once the tables load, the next step is the SQL converter and runner that writes the same JSON files `run_synapse.py` does.

