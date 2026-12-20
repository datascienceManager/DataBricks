# Databricks notebook source
# MAGIC %md
# MAGIC # C-RNA · the weekly run, any week
# MAGIC Type the **week** in the box at the top (`W50`, `W51` ...; `auto` = the week that ended last Saturday). Nothing else changes
# MAGIC from week to week. Run the cells **in order, one at a time**. After a stop or a cluster restart: run Login, 0 and 1, then the cell
# MAGIC that stopped. Weeks go in order: a week's decks are built on the week before's.
# MAGIC
# MAGIC **Before you start:** Finance's revenue and budget workbooks for the week in `project/data/side_inputs/<week>/`. If that folder is
# MAGIC empty, cell 6 copies last week's there and says so.
# MAGIC
# MAGIC Every cell ends with a ✔ line saying what you should see. **If a cell stops with an error, do not try other cells:** the message
# MAGIC says what to do; if it does not, keep the cell's output for later.

# COMMAND ----------

# MAGIC %md ### Login · your usual definitions of jdbcUrl, jdbcUsername, jdbcPassword (run it first, every time)

# COMMAND ----------

# MAGIC %run "/Users/gangahanumaiahm@tod.tv/Databricks_Code/05_FCode/All_Generic_Function_New_V2"

# COMMAND ----------

# MAGIC %md ### 0 · The week

# COMMAND ----------

dbutils.widgets.text('volume_root', '/dbfs/mnt/contentweekly/01_CRNAWeeklyReport')
dbutils.widgets.text('week', 'auto')          # auto, or W50, W51 ...
dbutils.widgets.text('year', '')              # only with an explicit week from another year, e.g. W52 run in January: 2026
VOL = dbutils.widgets.get('volume_root').rstrip('/')
import os, sys, csv, shutil, subprocess, importlib
from pathlib import Path
import crna_job_lib as J, crna_sql_runner as R, crna_q26 as Q
for m in (J, R, Q): importlib.reload(m)                   # the files in this folder as they are now
r = J.Run(VOL, dbutils.widgets.get('week').strip(), dbutils.widgets.get('year').strip())
WEEK, YEAR = r.N, r.year
SQL = r.v('sql', WEEK, f'{WEEK}_SQL')
OUT = r.v('data', f'{WEEK}_Output')
print(r)
# ✔ e.g. "C-RNA W50 2026 (Sun 06 Dec to Sat 12 Dec 2026), layout W49"

# COMMAND ----------

# MAGIC %md ### 1 · The Synapse login (needed by cells 2–4)

# COMMAND ----------

jdbc = dict(url=jdbcUrl, user=jdbcUsername, password=jdbcPassword)
R.check(spark, jdbc)
# ✔ "connected: DWH · server time ..."

# COMMAND ----------

# MAGIC %md ### 2 · The week's SQL files (rolled from the week before; skipped when they are already there)

# COMMAND ----------

if len(list(SQL.glob('[0-9][0-9]_*.sql'))) < 80:
    res = subprocess.run([sys.executable, str(r.v('sql', 'tools', 'generate_week.py')), WEEK, '--year', str(YEAR)],
                         cwd=str(r.vproj), capture_output=True, text=True, env=dict(os.environ, CRNA_HOME=str(r.vproj)))
    print(res.stdout[-2000:])
    for z in r.v('sql', WEEK).glob('*.zip'): z.unlink()     # the Windows zip: the mount cannot write zips, and it is not needed here
    if res.returncode != 0:
        if len(list(SQL.glob('[0-9][0-9]_*.sql'))) >= 80 and 'zip' in res.stderr.lower():
            print('note: only the convenience zip for Windows failed (the mount cannot write zips); the 80 SQL files are written')
        else:
            print(res.stderr[-3000:]); raise RuntimeError('generate_week.py failed: see above')
print(len(list(SQL.glob('[0-9][0-9]_*.sql'))), 'SQL files in', SQL)
# ✔ "80 SQL files in .../sql/W50/W50_SQL"

# COMMAND ----------

# MAGIC %md ### 3 · Run the 80 files (about 1.5–2 hours)
# MAGIC You can close the browser; do not stop the cluster. If it stops: Login, cells 0, 1, then this cell again (finished files are skipped).
# MAGIC File 26 runs on Spark: incremental (last 6 weeks recomputed), or a full rebuild in the first week of a month (longer).

# COMMAND ----------

LOCAL = Path(f'/local_disk0/crna_sql/{WEEK}'); LOCAL.mkdir(parents=True, exist_ok=True)
OUT.mkdir(parents=True, exist_ok=True)
for f in OUT.glob('*'):                                      # results already on the mount count as done
    if not (LOCAL / f.name).exists(): shutil.copyfile(f, LOCAL / f.name)
log = R.run_week(spark, jdbc, SQL, LOCAL, spark_files={26: 'auto'}, history=f'{VOL}/history', spark_source='synapse')
shutil.copytree(LOCAL, OUT, dirs_exist_ok=True)
print(len(list(OUT.glob('*.json'))), 'exports in', OUT)
# ✔ "79 exports in .../data/W50_Output"

# COMMAND ----------

# MAGIC %md ### 4 · Check the SQL results

# COMMAND ----------

latest = {}
for x in csv.DictReader(open(OUT / '_run_log.csv', encoding='utf-8')): latest[x['file']] = x
bad = [f"{f[:2]} {x['status']}: {x['error'][:150]}" for f, x in latest.items() if x['status'] != 'ok']
print(len(list(OUT.glob('*.json'))), 'exports ·', len(latest), 'files ·', 'all ok' if not bad else 'NOT OK:\n' + '\n'.join(bad))
if bad: raise RuntimeError('some SQL files failed: run cell 3 again (it reruns only the failed ones), then this cell')
# ✔ "79 exports · 79 files · all ok"  (as for W49: file 27 runs only if file 26 fails)

# COMMAND ----------

# MAGIC %md ### 5 · Set up the build (LibreOffice and the Python packages; about 5–8 minutes after a cluster restart, else seconds)

# COMMAND ----------

if subprocess.run([sys.executable, '-c', 'import ensurepip'], capture_output=True).returncode != 0:
    subprocess.run(['apt-get', 'install', '-y', '-q', 'python3.12-venv'], capture_output=True,
                   env=dict(os.environ, DEBIAN_FRONTEND='noninteractive'))
if not shutil.which('soffice'):
    subprocess.run(['bash', f'{VOL}/init/crna_build_init.sh'], capture_output=True,
                   env=dict(os.environ, CRNA_FONTS_DIR=f'{VOL}/project/kit/C-RNA_offline_kit/fonts'))
print('LibreOffice:', shutil.which('soffice'))
J.ensure_venv(VOL)
# ✔ "LibreOffice: /usr/bin/soffice" and the venv path

# COMMAND ----------

# MAGIC %md ### 6 · The working copy and the checks before the build

# COMMAND ----------

J.build_lock(r)                                # one week's build at a time on this cluster
J.check_exports(r)
J.stage_local(r)
draft = r.kit('out', f'C-RNA - {r.PL} - Weekly Performance draft v6.pptx')
fin = J.revenue_sheet_ok(r)
fc = r.kit('beta2', 'cache', f'chronos_{WEEK}.json').exists()
print(f'\n{r.PL} kit draft on the cluster:', draft.exists())
print('Finance sheet', f'"Target {r.we:%b %Y}":', fin or 'MISSING')
print('Forecast:', 'cached' if fc else ('made by Chronos-2 in cell 7 (about 5–15 minutes)'
                                        if (r.vol / 'models' / 'chronos-2' / 'config.json').exists() else 'NO MODEL FILES'))
if not draft.exists(): raise RuntimeError(f'{r.PL} is not built yet: build {r.PL} first (weeks go in order)')
if not fin: raise RuntimeError(f'no Finance workbook with the sheet "Target {r.we:%b %Y}": put it in project/data/side_inputs/{WEEK}/ and run this cell again')
# ✔ "... exports present, none missing", "local copy ready", draft True, a Finance file name, a Forecast line

# COMMAND ----------

# MAGIC %md ### 7 · The kit (20–35 minutes)

# COMMAND ----------

import time; t7 = time.time()
out7 = J.run_steps(r, ['stage', 'winback', 'chronos', 'pack', 'mi'], task='kit_core'); J.sync_back(r)
summary, fails = J.pack_checks(r, out7, since=t7)
print('\nkit checks:', summary[0] if summary else '(no summary line found)')
for f in fails: print('  ', f)
d2c = J.d2c_block_value(fails)
if fails:
    raise RuntimeError(('the Finance D2C check failed: see cell 7b. ' if d2c else '') + 'Kit checks failed: see the FAIL lines above.')
# ✔ "kit checks: NN of NN checks pass" and no FAIL lines

# COMMAND ----------

# MAGIC %md ### 7b · Only if cell 7 stopped on the Finance D2C check
# MAGIC Finance's summary line for D2C (sheet "Target <Mon> <Year>") does not equal Finance's own D2C block for the week (sheet
# MAGIC "Forecast - D2C ..."). For W49 the line was set to the block's figure (`RNA_FIN_OVERRIDE`), and the pages say the line was
# MAGIC updated. This cell does the same for this week with the block figure the check printed, then builds pack and Model Insights
# MAGIC again. Tell Finance which figure the decks show. If the check failed on anything other than the D2C line, do not run this cell.
# MAGIC After a cluster restart: Login, cells 0, 5 and 6 first, then this one.

# COMMAND ----------

import time
d2c = globals().get('d2c') or J.d2c_block_value(J.pack_checks(r)[1])      # also after a cluster restart
if d2c is None: raise RuntimeError('cell 7 did not stop on the D2C check: nothing to do here')
J.set_fin_override(r, d2c)
t7 = time.time()
out7 = J.run_steps(r, ['stage', 'pack', 'mi'], task='kit_core'); J.sync_back(r)
summary, fails = J.pack_checks(r, out7, since=t7)
print('\nkit checks:', summary[0] if summary else '(no summary line found)')
for f in fails: print('  ', f)
if fails: raise RuntimeError('kit checks still fail: see the FAIL lines above')
# ✔ "kit checks: NN of NN checks pass" and no FAIL lines

# COMMAND ----------

# MAGIC %md ### 8 · Linear and errors-and-churn (a few minutes)

# COMMAND ----------

out = J.run_steps(r, ['linear', 'ec'], task='linear_ec'); J.sync_back(r)
# ✔ ends with "== done"

# COMMAND ----------

# MAGIC %md ### 9 · The three decks (about a minute)

# COMMAND ----------

out = J.run_steps(r, ['wp', 'es', 'mimap', 'plog', 'words', 'bb'], task='assemble'); J.sync_back(r)
# ✔ "80 slides" (wp), "13 slides" (es), Blue Book parts, "== done"

# COMMAND ----------

# MAGIC %md ### 10 · QA
# MAGIC "headline needs 3 lines" is a layout note (W49 had seven): go on, and look at those slides in the PDFs. Anything else: stop.

# COMMAND ----------

out = J.run_steps(r, ['qa'], task='qa')
notes, problems = J.qa_lines(out)
print('\nheadlines to look at in the PDFs:', notes or 'none')
print('other problems:', problems or 'none')
if problems: raise RuntimeError('QA found problems other than headline length: see above, do not send the decks')
# ✔ "other problems: none"

# COMMAND ----------

# MAGIC %md ### 11 · PDFs and publish (5–15 minutes)

# COMMAND ----------

out = J.run_steps(r, ['pdf', 'publish'], task='render_publish'); J.sync_back(r)
J.build_lock(r, take=False)
files = sorted(os.listdir(r.v('decks', WEEK)))
print(files)
print('download them from: contentweekly/01_CRNAWeeklyReport/project/decks/' + WEEK)
if len([f for f in files if f.endswith(('.pptx', '.pdf'))]) < 6: raise RuntimeError('fewer than 6 files in the decks folder')
# ✔ 6 files: the Executive Summary, Weekly Blue Book and Weekly Performance, each .pptx and .pdf
