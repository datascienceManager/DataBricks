✅ **Model Insights is done for W49:** 137 slides, and the links into the Weekly Performance deck were updated. The Conviva cut worked (186 later rows left out).

**I need to correct one thing from my plan.** The `stage` line shows where the kit actually takes Finance's workbooks from:
```
side input Sep_2026_Revenue_Forecast_Target_details.xlsx -> …/addons/revenue
```
It copies them from **`project/data/side_inputs/<week>/`**, as you did for W49. My step B0 was wrong to send you to the `addons` folders. Please ignore it, and **don't delete anything in `addons`.** Here is the corrected B0 for W50:

> Put Finance's revenue workbook (and the budget workbook) in `project/data/side_inputs/W50/`. If Finance sent nothing new, copy the same two files you used for W49 from `side_inputs/W49/` into `side_inputs/W50/`. Do the same for W51.

Cell 6 checks this. It must show `Finance sheet "Target Dec 2026": …/side_inputs/W50/…`. If it says MISSING, the files aren't in that folder. The `weekly_run` you imported only has the old folder name in its heading text and in that MISSING message. The code itself is fine, so you don't need to re-import it.

**Next, A2 to A5, in the same notebook, one at a time:**

```python
out = J.run_steps(r, ['linear', 'ec'], task='linear_ec'); J.sync_back(r)
```
```python
out = J.run_steps(r, ['wp', 'es', 'mimap', 'plog', 'words', 'bb'], task='assemble'); J.sync_back(r)
```
```python
out = J.run_steps(r, ['qa'], task='qa'); print('QA problems:', J.qa_problems(out) or 'none')
```
At this point, the QA cell must print `QA problems: none`. If not, send me the output before going on.
```python
out = J.run_steps(r, ['pdf', 'publish'], task='render_publish'); J.sync_back(r)
import os; print(sorted(os.listdir(r.v('decks', 'W49'))))
```
