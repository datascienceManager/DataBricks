That's common: only admins can create catalogs. You probably don't need one, though. Creating a schema or a Volume inside a catalog that already exists is often allowed.

**Step 1: find a place you can write (one cell)**
Paste this into a Python notebook attached to your cluster and run it. It tries each catalog you can see and stops at the first one where it can create the `crna` schema and Volume:

```python
found = None
for c in [r[0] for r in spark.sql("SHOW CATALOGS").collect()]:
    if c in ('system', 'samples', 'hive_metastore', '__databricks_internal'): continue
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{c}`.crna")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS `{c}`.crna.crna")
        found = f'/Volumes/{c}/crna/crna'; break
    except Exception as e:
        print('no  ', c, '-', str(e).splitlines()[0][:110])
        for s in [r[0] for r in spark.sql(f"SHOW SCHEMAS IN `{c}`").collect()][:30]:   # a schema where you may add a Volume
            try:
                spark.sql(f"CREATE VOLUME IF NOT EXISTS `{c}`.`{s}`.crna")
                found = f'/Volumes/{c}/{s}/crna'; break
            except Exception:
                pass
        if found: break
print('\nYour Volume path:', found or 'none found: see Step 2')
```

If it prints a path, that's your `VOL` and `volume_root`. Create the `upload` folder there and upload the two zips.

**Step 2: if it finds nothing**
Either option works:
- **Ask the admin for a Volume.** Ask for "a schema and a managed Volume I can write to, e.g. `<catalog>.crna.crna`". It's a small request, and the weekly job needs a permanent home anyway.
- **Use the storage you already use.** Your parquet is under `/mnt/dimsubscriber` and `/mnt/viewershipinfo`, so you can likely write to a folder there. The code works with a path like `/dbfs/mnt/dimsubscriber/crna` in place of `/Volumes/...`. You'd upload the two zips into that container's `crna/upload/` folder with the Azure portal or Storage Explorer, as you do with AzureStor. This is fine for the W48 rebuild. For the scheduled job later, a Volume is still the better home.

Send me what the cell prints.
