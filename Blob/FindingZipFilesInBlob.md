Here are all the steps from where you are now. Steps 1 and 2 go in one new notebook; Step 3 is in a notebook that Step 2 creates.

---

### Step 1 · Find the path and move the zips into `upload/`

Create a new **Python** notebook, attach it to your cluster, and run this in the first cell:

```python
m = [x for x in dbutils.fs.mounts() if 'contentweekly' in x.source]
for x in m: print(x.mountPoint, '->', x.source)
if not m: raise Exception('contentweekly is not mounted: upload the zips to dbfs:/mnt/test/crna/upload/ instead')

mp = m[0].mountPoint
base = f'dbfs:{mp}/01_CRNAWeeklyReport'
dbutils.fs.mkdirs(f'{base}/upload')
for f in ['crna_project_package.zip', 'crna_weekly_workflow.zip']:
    try: dbutils.fs.mv(f'{base}/{f}', f'{base}/upload/{f}')
    except Exception as e: print('not moved:', f, '-', str(e)[:120])
display(dbutils.fs.ls(f'{base}/upload'))
VOL = f'/dbfs{mp}/01_CRNAWeeklyReport'
print('\nYour path (VOL and volume_root):', VOL)
```

You should see both zips listed and a path printed. Note the path.

---

### Step 2 · Import the notebooks into your workspace

In the **same notebook**, run this in the next cell. It uses `VOL` from Step 1:

```python
import zipfile, base64, os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat, Language

w = WorkspaceClient()
me = w.current_user.me().user_name
dest = f'/Users/{me}/crna_job'
with zipfile.ZipFile(f'{VOL}/upload/crna_weekly_workflow.zip') as z:
    for n in z.namelist():
        name = n.replace('\\', '/')
        if name.endswith('/') or '/' not in name: continue
        rel = name.split('/', 1)[1]
        data = z.read(n)
        path = f'{dest}/{rel}'
        w.workspace.mkdirs(os.path.dirname(path))
        b64 = base64.b64encode(data).decode()
        if data.startswith(b'# Databricks notebook source'):
            w.workspace.import_(path[:-3], content=b64, format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=True)
        else:
            w.workspace.import_(path, content=b64, format=ImportFormat.AUTO, overwrite=True)
        print('imported', rel)
print(f'\nDone. Open Workspace > Users > {me} > crna_job > src > 90_first_run_W48')
```

It lists the imported files and ends with "Done".

---

### Step 3 · Run the first two cells of `90_first_run_W48`

1. Go to **Workspace → Users → your name → crna_job → src → `90_first_run_W48`** and open it.
2. Attach it to your cluster.
3. At the top, in the **volume_root** box, paste the path from Step 1, e.g. `/dbfs/mnt/.../01_CRNAWeeklyReport`.
4. Run **cell 0**, then **cell 1** (checks the cluster), then **cell 2** (unpacks the project; takes a few minutes).

Cell 2 ends with a list in which every line should start with `ok`.

---

**Send me:** the output of Step 1, then the output of cells 1 and 2. Stop at the first error and send it, rather than going on.
