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


**Below are the detail steps**

The three decks come from Python code you already have. They don't come from the SQL directly. The SQL only produces the JSON files, so the Databricks work is feeding that same code and running it on the cluster.

**How the decks are built today**
1. The 80 SQL files produce 80 JSON files, written in the format `run_synapse.py` uses.
2. The 16 steps in `pipeline/run_week_all.py` read those JSON files. They build the Weekly Performance, Executive Summary and Weekly Blue Book decks, using last week's decks as templates.
3. Nothing after step 1 talks to Synapse, so it can run on a Databricks cluster unchanged.

**How to do it in Databricks, in order**
1. **Load the tables.** This is `crna_tables.py`, which you have now.
2. **Run the 80 queries on Spark.** A converter turns each T-SQL file into Spark SQL and writes the results as JSON in the same format as before. I'll build this next. Everything downstream depends on it.
3. **Check it against W48.** Rebuild W48 and compare it, result set by result set, with your existing `data/W48_Output`. If the numbers match, the SQL stage is done.
4. **Put the pipeline code and inputs in a Unity Catalog Volume.** That means `pipeline/`, `product_log/` and the kit, plus last week's three decks, the settings file for the week, the Finance workbooks, and the Chronos forecasting model weights (about 460 MB).
5. **Run the build steps from a notebook or job.** The command is `python pipeline/run_week_all.py W49 --layout-week W48`. The chronos, mi and pack steps must run one after another on the same node.
6. **Publish.** The three .pptx files, and the PDFs if you want them, are copied to the place you choose.

**What needs care on the cluster**
- **Python version.** The kit is pinned to Python 3.13, and your Databricks Runtime 16.4 probably has 3.12. Use a virtual environment with the nearest package versions.
- **LibreOffice.** The PDF step and the Blue Book need it (about 2 GB). It needs an init script or a custom image. The diagnostic cell I gave earlier checks whether it's already there.
- **Writing the output.** Build on the cluster's local disk and copy the finished files to the Volume. Volumes can fail on the zip-style writes that .pptx files use.
- **Weekly typed numbers.** Several decks have numbers typed into the code each week, such as tiles, top-10 lists and the winback dates. They should move into a `config/W49.yaml` file. Product Log page 1 also has a hardcoded month of October that breaks from W49.
- **W49 and the Finance sheet.** W49 ends on 5 December, so it needs Finance's "Target Dec 2026" sheet.

**Two ways to run it**
- **Quickest to first deck:** run the existing pipeline as it is, as a Databricks job.
- **Cleaner but slower:** convert each step to run on Spark. I'd leave this until the first way works.

I'd build the Spark SQL converter next. Please send me the diagnostic output from the earlier cell, and tell me where you want the finished decks delivered. Is a Volume, SharePoint or email right?
