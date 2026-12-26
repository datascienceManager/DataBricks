Yes. The simplest way is from Databricks: copy the folder to a **backup folder next to it** in the same container. Your work folder isn't touched.

## Option 1 · Backup from a Databricks notebook (recommended)
**a) See how big it is** (it only reads):
```python
def size(p):
    t = n = 0
    for f in dbutils.fs.ls(p):
        if f.isDir(): a, b = size(f.path); t += a; n += b
        else: t += f.size; n += 1
    return t, n
for part in ['project', 'history', 'runs']:
    t, n = size(f'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport/{part}')
    print(f'{part:8} {t/1e9:6.2f} GB  {n} files')
```

**b) Make the backup.** Pick one of the two cells.

*Everything* (before big changes; takes a few minutes per GB):
```python
import datetime as dt
src = 'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport'
dst = f'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport_backups/{dt.datetime.now():%Y%m%d_%H%M}'
for part in ['project', 'history']:
    dbutils.fs.cp(f'{src}/{part}', f'{dst}/{part}', recurse=True); print('copied', part)
print('backup in', dst)
```

*Code only* (quick, before a code fix like today's):
```python
import datetime as dt
src = 'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport/project'
dst = f'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport_backups/{dt.datetime.now():%Y%m%d_%H%M}_code'
for part in ['pipeline', 'sql/tools', 'kit/C-RNA_offline_kit/settings']:
    dbutils.fs.cp(f'{src}/{part}', f'{dst}/{part}', recurse=True); print('copied', part)
print('backup in', dst)
```

**c) Check the copy is complete:**
```python
for part in ['project', 'history']:
    print(part, size(f'{src}/{part}'), '->', size(f'{dst}/{part}'))
```
✔ You should see the same GB and number of files on both sides. For the code-only backup, use `pipeline` instead of `project` and leave out `history`.

**What's in each part:**
- `project`: the code, kit, SQL, the weekly results, Finance inputs and the delivered decks.
- `history`: file 26's saved history. Back it up too, because rebuilding it takes hours.
- `runs`: only logs, so you can skip it.

**To restore one file**, e.g. `week_decks.py`, copy it back from the backup with the same command, the other way round:
```python
dbutils.fs.cp(f'{dst}/project/pipeline/build/week_decks.py',
              'dbfs:/mnt/contentweekly/01_CRNAWeeklyReport/project/pipeline/build/week_decks.py')
```

## Option 2 · A copy on your laptop
Use **Azure Storage Explorer**, Microsoft's free desktop app. Sign in, open *mlblobman01 → Blob Containers → contentweekly*, right-click `01_CRNAWeeklyReport`, choose **Download**, and pick a folder. It's useful as an offline copy. The Azure portal itself can't download a whole folder.

## Good to know
- Backups stay in the same storage account. If you have the space, a monthly laptop copy (Option 2) protects against the storage account itself being lost.
- Ask your Azure admin whether **soft delete** or **versioning** is enabled on `mlblobman01`. If it is, deleted or overwritten files can be recovered for a set number of days, even without your own backup.
- For today's fix, the fix cell already saves the original `week_decks.py`. A code-only backup first is an extra safety net and takes under a minute.
