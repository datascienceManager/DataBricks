Understood. Below is the whole plan in order. Each step says what you should see. If what you see is different, **stop and send me the output** and don't try anything else. The weeks must run in order (W49 → W50 → W51), because each week's decks build on the previous week's.

---

## Step 0 · Replace two files (5 min, once)

1. **`crna_job_lib.py`**: replace it in the same place you put it last time. It's the version from my previous message plus one more safety change. If you get a new Finance workbook, the cluster no longer keeps the old one next to it.
2. **`weekly_run.py`**: import it as a notebook into the same workspace folder as your other notebooks (folder → ⋮ → Import → File). If an older `weekly_run` is there, delete it first.

---

## Part A · Finish W49 (in the notebook you're using now, about 1 hour)

**A1 · Model Insights**
```python
import importlib; importlib.reload(J)
J.stage_local(r)
out = J.run_steps(r, ['stage', 'mi'], task='kit_core'); J.sync_back(r)
```
✔ You should see a line `… rows after W49 left out`, and at the end the run finishes without `RuntimeError`.

**A2 · Linear and errors**
```python
out = J.run_steps(r, ['linear', 'ec'], task='linear_ec'); J.sync_back(r)
```

**A3 · The three decks**
```python
out = J.run_steps(r, ['wp', 'es', 'mimap', 'plog', 'words', 'bb'], task='assemble'); J.sync_back(r)
```

**A4 · QA**
```python
out = J.run_steps(r, ['qa'], task='qa'); print('QA problems:', J.qa_problems(out) or 'none')
```
✔ It must say `QA problems: none`. If it lists anything, send it to me and don't continue.

**A5 · PDFs and publish**
```python
out = J.run_steps(r, ['pdf', 'publish'], task='render_publish'); J.sync_back(r)
import os; print(sorted(os.listdir(r.v('decks', 'W49'))))
```
✔ You should see the 3 `.pptx` and 3 `.pdf` files. W49 is done. Download them from `project/decks/W49`.

---

## Part B · W50 (in `weekly_run`, about 3 hours, mostly waiting)

**B0 · Finance files (before you start).** If Finance sent you newer revenue or budget workbooks, upload them to `project/kit/C-RNA_offline_kit/inputs/addons/revenue/` and `…/addons/budget/`. Delete the old one, so there's **one revenue and one budget workbook**. If you got nothing new, leave them as they are.

**B1 · Cell 0.** In the `week` box at the top, type **`W50`**. Run cell 0.
✔ The output shows W50, 6 Dec–12 Dec 2026, with layout week W49.

**B2 · Cell 1.** Above `jdbc = dict(...)`, paste the same lines that define `jdbcUrl`, `jdbcUsername` and `jdbcPassword` in cell 0 of `12_sql_on_databricks`. Run it.
✔ The connection check passes.

**B3 · Cell 2.**
✔ `80 SQL files in …/W50_SQL`. A note about the "zip" is normal.

**B4 · Cell 3: the 80 SQL files (about 1.5–2 hours).** You can close the browser, but don't stop the cluster. If it stops, start the cluster, run cell 0, cell 1, then cell 3 again. Files that already finished are skipped.

**B5 · Cell 4.**
✔ `… exports · 80 files · all ok`. If it says NOT OK, send it to me.

**B6 · Cells 5 and 6.** Cell 6 must show:
- `W49 kit draft on the cluster: True`
- `Finance sheet "Target Dec 2026": <a file name>` (not MISSING)
- `Forecast: made by Chronos-2 in cell 7`
- `Finance revenue files:` followed by **one** name

**B7 · Cells 7, 8, 9, 10, 11, in order, one at a time.** These are the same steps as A1–A5.
- In cell 7, if `pack` reports **`FAIL Finance: D2C total revenue block = forecast line`**, send me the lines around it. Don't change the Finance workbook. It's the same December check as W49, and I'll tell you the exact correction.
- Cell 10 must say `QA problems: none`.
- Cell 11 lists the 6 files in `decks/W50`.

---

## Part C · W51: the same, plus a way to save 2 hours

As soon as **W50's cell 4 says "all ok"**, you can start W51's SQL while W50 builds its decks:

1. Workspace → `weekly_run` → ⋮ → **Clone**, and call the copy `weekly_run_W51`.
2. In the copy, set `week` = **`W51`** and run **only cells 0, 1, 2, 3, 4**.
3. **Don't run cells 5–11 in the W51 copy until W50's cell 11 has finished.** Both weeks use the same working copy on the cluster, and W51's decks need W50's.
4. When W50 is done, go back to `weekly_run_W51` and run cells 5 → 11, the same as B6–B7.

---

**Rough timing:** W49 about 1 hour. W50 about 3 hours. W51 adds about 1 hour if its SQL runs during W50's build. If you get the Finance answer on D2C (15.63 vs 15.72) meanwhile, tell me. W49 uses 15.63 until then.

Send me the output whenever a step doesn't match the ✔ line, and I'll give you the exact next cell.
