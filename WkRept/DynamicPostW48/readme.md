Here's the guide for this stage, step by step. It has four parts, and you'll do everything in the browser.

- **Part A:** bring the new files into Databricks.
- **Part B:** find the names of your Synapse login.
- **Part C:** run the test notebook, one cell at a time.
- **Part D:** send me the results.

Stop at the first error and send me a screenshot. Don't try to fix the code yourself.

---

## Part A · Bring the new files into Databricks (about 10 minutes)

**A1. Keep your working notebook.**
1. Go to **Workspace → Users → gangahanumaiahm@tod.tv → crna_job → src**.
2. Right-click **90_first_run_W48** → **Rename** → `90_first_run_W48_done` → OK.
   (The import in A3 overwrites the notebook with that name, so this keeps your edited version safe.)

**A2. Upload the new zip.**
1. Azure portal → **Storage accounts → mlblobman01 → Containers → contentweekly → 01_CRNAWeeklyReport → upload**.
2. Click **Upload**, choose the new `crna_weekly_workflow.zip` from your Downloads, and tick **Overwrite if files already exist**. Then click **Upload**.
3. If your browser saved it as `crna_weekly_workflow (1).zip`, rename it to `crna_weekly_workflow.zip` before uploading.

**A3. Import the notebooks.**
1. Open the notebook where you ran the import cell before (Step 2 of the earlier guide).
2. Attach it to your cluster (top right).
3. If it's a fresh session, add this line at the top of the import cell:
   ```python
   VOL = '/dbfs/mnt/contentweekly/01_CRNAWeeklyReport'
   ```
4. Run the import cell (Shift + Enter). It lists `imported ...` lines and ends with "Done".

**A4. Check.** In **crna_job → src** you should now see:
- notebooks: **12_sql_on_databricks**, 10_sql_suite, 90_first_run_W48 (new) and 90_first_run_W48_done (yours);
- files: **crna_sql_runner.py**, **crna_q26.py**, **compare_exports.py**.

---

## Part B · Find the names of your Synapse login (about 5 minutes)

The notebook needs the same Synapse login you already use to read Synapse tables. It needs only the **names** of where it's stored, never the password itself.

**B1.** Open one of your own notebooks where you read from Synapse (the one with `spark.read.format("jdbc")`).

**B2.** Find the lines that set `jdbcUrl`, `jdbcUsername` and `jdbcPassword`. You'll see one of two things:

- **They read from a secret**, e.g. `jdbcUsername = dbutils.secrets.get(scope = "XYZ", key = "abc")`. Write down the **scope** name and the three **key** names (for the URL, user and password).
- **They're typed in directly.** Then in Part C use **option 2** below, which reuses the same lines.

**B3. Not sure?** Run this in any Python cell. It shows only names, never passwords:
```python
print(dbutils.secrets.listScopes())
```
Then, for a scope that looks right:
```python
print(dbutils.secrets.list('SCOPE_NAME_HERE'))
```

---

## Part C · Run the test notebook (one cell at a time)

Open **crna_job → src → 12_sql_on_databricks** and attach it to your cluster. Run each cell with **Shift + Enter**, and wait for it to finish (green tick) before running the next.

### Cell 0 · Settings and login
1. At the top, the **volume_root** box should show `/dbfs/mnt/contentweekly/01_CRNAWeeklyReport`. If it doesn't, type it in.
2. In the cell, find the three lines containing `CHANGE_`.
   - **Option 1 (secret):** replace `CHANGE_scope` with your scope name and the three `CHANGE_..._key` with your key names, inside the quotes.
   - **Option 2 (your existing lines):** delete the three `jdbc = dict(... dbutils.secrets.get ...)` lines. Paste your own `jdbcUrl = ...`, `jdbcUsername = ...` and `jdbcPassword = ...` lines in their place, then add this line below them:
     ```python
     jdbc = dict(url=jdbcUrl, user=jdbcUsername, password=jdbcPassword)
     ```
3. Run it. **Expected:** `SQL files: 80 in …/project/sql/W48/… | reference exports: 79`.

### Cell 1 · Connect to Synapse (under a minute)
**Expected:** `connected: DWH · server time 2026-12-19 …` and a line starting `Microsoft Azure SQL Data Warehouse`.
**If you see "Login failed":** the login names in cell 0 are wrong. Recheck Part B.

### Cell 2 · Three small SQL files on Synapse (2–5 minutes)
**Expected:** lines like `ok  55_ent_ly_calendar_W48.sql …`, then a comparison per file, with each result set saying **`same`**.
A few rows differing is fine. W48's files were made on 29 November, and some data has changed since. Just send me the output.

### Cell 3 · File 26 on Spark, full (20–60 minutes)
This is the big one: it reads about 23 months of viewing from your parquet, once.
- You can leave the page while it runs. Don't stop the cluster.
- **Expected:** `q26 full: days 2025-01-01 to 2026-11-28`, then the comparison with W48, one line per result set (2310, 2320, 2321, 2322, 2323), ideally all **`same`**.
- **What to look for:** if the differences show peak times exactly **3 hours apart** (e.g. `20:13` against `23:13`), tell me. It's a one-line time-zone fix.

### Cell 4 · File 26 incremental (a few minutes)
This is what will run every week. **Expected:** all lines **`same`**. That shows the quick weekly version gives the same answer as the full one.

### Cell 5 · Skip it for now
It runs all 80 files and takes about 2 hours. We'll do it after cells 1–4 are clean.

---

## Part D · Send me the results

Send a screenshot, or copy the text, of the output of **cells 0 to 4**. If any cell shows a red error, stop there and send that.

Once these are clean, the next steps are:
1. switch the weekly job to run the SQL from Databricks (`sql_mode=databricks`);
2. make the next heavy queries incremental (46, 65, 66, 63).

Would you like this guide as a PDF as well?




## Is it Dynamic ?


Yes. After the one-time setup, nothing in this part needs a person each week. There are a few limits to know about.

**What adjusts by itself each week**
- **The SQL dates.** The job's SQL step rolls last week's 80 T-SQL files forward with `generate_week.py`, so the dates inside them move on a week automatically.
- **File 26's dates.** The Spark version reads the week from the file itself (its `DECLARE @WS` line) and works out year to date, last year, month to date and the comparison windows from it. That includes the change to 2027, which I tested.
- **The history.** Each run recomputes the last 6 weeks, saves the result as a new version, and keeps the previous version as a backup.
- **A missed week.** If a week is skipped, the next run notices the gap and recomputes from the last day it has. I tested this as well.
- **A safety net.** If the Spark version of file 26 fails, the runner runs the original T-SQL file on Synapse instead, so the week still gets its data.

**What isn't automatic, or needs a decision**
1. **`12_sql_on_databricks` is a one-time check for W48.** It isn't part of the weekly run. The weekly job uses `10_sql_suite`.
2. **If someone changes the rules inside T-SQL file 26,** the Spark version doesn't know. It's a separate copy of those rules. Whoever changes the T-SQL must change `crna_q26.py` the same way, then run one full rebuild. This is the main thing to agree in the team.
3. **Corrections older than 6 weeks aren't picked up.** A full rebuild once a month, or at least at the start of each year, puts that right. It's one setting, `mode=full`.
4. **Only file 26 is incremental so far.** The other 79 files still run in full on Synapse each week. 46, 65, 66 and 63 are next.
5. **One-time setup:** the secret scope and key names for the Synapse login go into the job's parameters once.

**Still manual in the weekly run as a whole** (unchanged from before): Finance's revenue workbook, and the numbers typed into the deck code (tiles, top-10, winback dates) until they move into a settings file.

So, once cells 1–4 of the test notebook are clean and the job is set to `sql_mode=databricks`, the weekly SQL needs no one apart from those two manual inputs.
