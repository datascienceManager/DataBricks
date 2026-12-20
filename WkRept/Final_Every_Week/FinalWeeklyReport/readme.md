I went through `weekly_run` cell by cell against the kit's own code, and I'm glad I did. **Three things would have gone wrong for W50 with you offline.** All three are fixed in `crna_job_lib.py` and `weekly_run.py`. I tested each fix on sample files.

1. **W49's D2C correction (15.63) would have been copied into W50 without anyone noticing.** The kit makes each week's settings file by copying the latest week's. Now, when the W50 settings are made, last week's correction is left out. W50 shows Finance's own figures.
2. **A failed Finance check doesn't stop the kit.** For W49 it carried on with "84 of 85". Cell 7 now stops on any FAIL line. If the FAIL is the D2C check, cell **7b** applies the same fix you used for W49, using the figure the check printed, then rebuilds. The pages then say the line was updated, as they did for W49.
3. **The login.** `weekly_run` now starts with your `%run` cell, as notebook 12 does.

Other changes for working without me:
- Every cell ends with a ✔ line saying what you should see.
- A cell that finds a problem stops with a message saying what to do.
- If `side_inputs/W50/` is empty, cell 6 copies W49's Finance files and says so.
- QA only stops for real problems. "headline needs 3 lines" is listed for you to look at, not treated as an error.
- If you run W51's cell 6 while W50 is still building, it refuses and tells you why.

## Before you leave: one test (about 15 min)

The only part that has never run on Databricks is **Chronos-2**: W49 used your colleague's saved forecast, and W50 will make its own. Test it now on W49. The delivered W49 forecast is put back at the end, whatever happens.

1. Replace both files in `crna_job → src`: trash the old one, then Import, as before.
2. Start W50 in `weekly_run`: type `W50` in the week box, then run **Login, 0, 1, 2, 3**. Cell 3 takes about 2 hours.
3. **While cell 3 runs**, paste this into a new cell of your **W49 notebook** and run it:
```python
import importlib, shutil, json; importlib.reload(J)
r = J.Run('/dbfs/mnt/contentweekly/01_CRNAWeeklyReport', 'W49', '2026'); J.stage_local(r)
c = r.kit('beta2', 'cache', 'chronos_W49.json'); bak = c.with_name('chronos_W49_colleague.json')
shutil.copyfile(c, bak); c.unlink()
try:
    J.run_steps(r, ['chronos'], task='chronos_test')
    print('\nCHRONOS OK on Databricks:', c.exists(), sorted(json.load(open(c)))[:10])
finally:
    shutil.copyfile(bak, c); print('the delivered W49 forecast is back in place')
```
✔ You should see `CHRONOS OK on Databricks: True`. If you see an error, send me the output before you leave and I'll fix it.

## At the office

**W50:** run cells **4 → 11** in `weekly_run`, one at a time, checking each ✔ line. If 7 stops on the D2C check, run **7b**, then go on to 8. Tell Finance which D2C figure the decks show.

**W51:** once W50's cell 4 says "all ok", clone the notebook and set week **W51**. Run **Login, 0, 1, 2, 3, 4** while W50 builds. Run W51's **5 → 11** only after W50's cell 11 has finished.

**If a cell stops** with a message that doesn't say what to do, the earlier weeks are safe and nothing is half-delivered. Keep the output and send it to me when you can.

What I couldn't check from here: the Finance figures in whatever workbook you receive for W50 and W51, and how long Chronos takes. The test above covers Chronos.
