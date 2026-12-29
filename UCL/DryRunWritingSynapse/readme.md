Yes, everything below runs in Databricks. Paste these into new cells after your existing ones and run them in order.

**Cell 1: Settings** (replaces the old Step 1)

```python
%python
import hmac, hashlib, json, math, secrets, time
from pyspark.sql import functions as F, types as T, Window

dbutils.widgets.dropdown("mode", "dry_run", ["dry_run", "production"])
dbutils.widgets.text("secret_scope", "tod-ucg-kv")
dbutils.widgets.text("synapse_schema", "ucg")
dbutils.widgets.text("experiment_id", "TOD-D2C-UCG-20261215")
MODE, SCOPE, SYN, EXP = [dbutils.widgets.get(n) for n in ("mode", "secret_scope", "synapse_schema", "experiment_id")]

spark.conf.set("spark.sql.session.timeZone", "UTC")
CUTOFF = "2026-12-15 21:00:00"   # 16 Dec 2026 00:00 Qatar
VIEW = "Final_Dataset_Create_UniversalControlGroup"
SNAP = "ucg_snapshot_20261215"
OUTPUTS = ["ucg_assignment_ledger", "ucg_platform_flags", "ucg_operational_roster",
           "ucg_balance_tod", "ucg_balance_operational"]

def syn(x):
    return (x.option("url", jdbcUrl + ";useBulkCopyForBatchInsert=true")
             .option("user", jdbcUsername).option("password", jdbcPassword))

def syn_query(q):
    return syn(spark.read.format("jdbc")).option("query", q).load()

def syn_read(table):
    return syn(spark.read.format("jdbc")).option("dbtable", f"{SYN}.{table}").load()

def syn_exists(table):
    return syn_query("select count(*) as n from INFORMATION_SCHEMA.TABLES "
                     f"where TABLE_SCHEMA = '{SYN}' and TABLE_NAME = '{table}'").first()[0] > 0

def syn_save(df, table, types):
    (syn(df.coalesce(8).write.format("jdbc")).option("dbtable", f"{SYN}.{table}")
        .option("createTableColumnTypes", types).option("batchsize", 100000)
        .mode("errorifexists").save())
    saved, sent = syn_read(table).count(), df.count()
    assert saved == sent, f"{table}: saved {saved:,} of {sent:,} rows"
    print(f"{table}: {saved:,} rows saved")

def syn_exec(sql):
    p = spark._jvm.java.util.Properties()
    p.setProperty("user", jdbcUsername)
    p.setProperty("password", jdbcPassword)
    conn = spark._jvm.com.microsoft.sqlserver.jdbc.SQLServerDriver().connect(jdbcUrl, p)
    try:
        conn.createStatement().execute(sql)
    finally:
        conn.close()

print(MODE, "|", SCOPE, "|", SYN)
```

It should print `dry_run | tod-ucg-kv | ucg`. If not, correct the boxes at the top and run it again.

**Cell 2: Create the schema**

```python
%python
syn_exec("IF SCHEMA_ID('ucg') IS NULL EXEC('CREATE SCHEMA ucg')")
display(syn_query("select name, schema_id from sys.schemas where name = 'ucg'"))
```

**Cell 3: Who can read it**

```python
%python
display(syn_query("""select r.name as role_name, m.name as member_name
from sys.database_role_members x
join sys.database_principals r on r.principal_id = x.role_principal_id
join sys.database_principals m on m.principal_id = x.member_principal_id
where r.name in ('db_owner', 'db_datareader')"""))
```

**Cell 4: Test writing, then clean up**

```python
%python
t = time.time()
syn_save(spark.range(100000), "ucg_write_test", "id BIGINT")
print(f"{time.time() - t:.0f} seconds")
syn_exec("DROP TABLE ucg.ucg_write_test")
```

**Cell 5: Load the data** (replaces the old Step 2)

```python
%python
if MODE == "production":
    done = [t for t in OUTPUTS if syn_exists(t)]
    assert not done, f"Already in Synapse, do not redraw: {done}"
    if not syn_exists(SNAP):
        src = spark.table(VIEW)
        src = src.select([F.col(f"`{c}`").cast("string").alias(c.replace("(", "").replace(")", ""))
                          for c in src.columns]).cache()
        syn_save(src, SNAP, ", ".join(
            f"`{c}` VARCHAR({64 if c == 'customer_id' else 400})" for c in src.columns))
    data = syn_read(SNAP).withColumnRenamed("Primary_Payment_FrequentlyUsed", "Primary_Payment_(FrequentlyUsed)")
else:
    data = spark.table(VIEW)
data = data.cache()
source_n = data.count()
print(f"{MODE}: {source_n:,} rows loaded")
```

**Cells 6, 7 and 8: Use your existing cells, in this order**
- **Step 3 (Validate):** no change.
- **Step 4 (Draw):** change `"ucg_tod_key"` to `"tod-ucg-hmac-key"` and `"ucg_mar_key"` to `"mar-ucg-hmac-key"`.
- **Step 5 (Balance):** no change.

**Cell 9: Save** (replaces the old Step 6)

```python
%python
if MODE == "production":
    ids = "customer_id VARCHAR(64), arm VARCHAR(10)"
    bal = "holdout_group VARCHAR(10), variable VARCHAR(40), level VARCHAR(400)"
    syn_save(ledger.select("customer_id", "arm", "experiment_id"),
             "ucg_assignment_ledger", ids + ", experiment_id VARCHAR(64)")
    led = syn_read("ucg_assignment_ledger").cache()
    syn_save(led.select("customer_id", F.when(F.col("arm") == "CRM", 1).otherwise(0).alias("tod_marketing_eligible")),
             "ucg_platform_flags", "customer_id VARCHAR(64)")
    syn_save(led.filter("arm <> 'TOD_UCG'").select("customer_id", "arm"), "ucg_operational_roster", ids)
    syn_save(bal_tod, "ucg_balance_tod", bal)
    syn_save(bal_ops, "ucg_balance_operational", bal)
    print("Done. Read membership from the Synapse ledger from now on.")
else:
    print("Dry run finished. Nothing saved.")
```

Delete or skip the old Step 1, 2 and 6 cells so they don't run by mistake.




**Stop here for now** and send me:
1. The output of Cell 4 (rows and seconds)
2. The group counts from Step 4
3. Whether Cell 3 lists anyone outside TOD Analytics

Don't send customer IDs. Once those look right and your manager has signed off, including on who holds the admin login, change `mode` to `production` and rerun Cells 1 and 5 to 9. I'll give you the verify cell then.




**Second steps**

That's because the `secret_scope` box already existed from the earlier version and was left empty. Databricks keeps a box's old value, so the new default was ignored.

**Easiest fix:** type `tod-ucg-kv` into the `secret_scope` box at the top of the notebook, then run Cell 1 again.

**If you can't see the box,** run this in its own cell:

```python
%python
dbutils.widgets.remove("secret_scope")
```

Then run Cell 1 again. Keep these as two separate cells, because Databricks may not recreate a box in the same cell that removes it.

It should now print:

```
dry_run | tod-ucg-kv | ucg
```

Then carry on with Cell 2. Nothing has gone wrong: `dry_run` uses temporary keys, so the empty scope only matters in `production`.


**Third Steps**
Yes, as long as Cell 1 now prints `dry_run | tod-ucg-kv | ucg`. In `dry_run`, Cell 5 only reads your data and saves nothing.

**Before you run it**
- `Final_Dataset_Create_UniversalControlGroup` must exist in this session. If the cluster restarted or you get `TABLE_OR_VIEW_NOT_FOUND`, rerun your earlier dataset cells first. They include your export cell, which writes the CSV to `directcampaing` again, so skip that line if you don't need it.
- Cells 2 to 4 (schema, readers, write test) aren't needed for the dry run, but they must pass before `production`. If you skipped them, you can run them afterwards.

**What to expect**

Cell 5 should print something like `dry_run: 4,523,703 rows loaded`. The number may differ slightly if your source data has changed. It can take a while, because it rebuilds the whole dataset from Synapse.

**Then run, in order**
1. Step 3 (Validate)
2. Step 4 (Draw), with the two key names changed
3. Step 5 (Balance)
4. Cell 9 (Save), which should print `Dry run finished. Nothing saved.`

Send me the printed counts from Steps 3 and 4, plus the Cell 4 write test result if you have it.

**Forth Steps**

Because those are the names your keys have in Azure Key Vault. Step 4 asks the scope for a key **by name**, so the names have to match exactly.

| | Old scope `tod-ucg` | New scope `tod-ucg-kv` |
|---|---|---|
| TOD key | `ucg_tod_key` | `tod-ucg-hmac-key` |
| MAR key | `ucg_mar_key` | `mar-ucg-hmac-key` |

I wrote Step 4 when the keys were in your first scope. Key Vault doesn't allow underscores in names, so the new keys were given names with hyphens.

**If you don't change them,** `dry_run` still works, because it uses temporary keys and never looks up the names. `production` would stop with a "secret does not exist" error. Nothing would be damaged, but it's better to fix it now.

**These are the two lines to change in Step 4:**

```python
f, k1 = select_exact(eligible, get_key("tod-ucg-hmac-key"), "tod_ucg", 7)
```

```python
g, k2 = select_exact(rest, get_key("mar-ucg-hmac-key"), "mar_ucg", 7)   # separate key
```

Change only the name inside `get_key(...)`. Leave `"tod_ucg"`, `"mar_ucg"` and `7` as they are, because they're part of how the groups are drawn.


