"""crna_tables.py : read every table the 80 C-RNA SQL files use into Spark, as temp views.

Why temp views with flat names: the SQL says DIM.Subscribers, dbviews.ViewerSessions, Cleeng.TransactionReport. A temp view cannot
carry a schema, so each table is registered as <schema>_<table> in lower case (dim_subscribers, dbviews_viewersessions,
cleeng_transactionreport ...), as your sparklyr code does with sdf_register. rewrite_names() turns the SQL's names into these
(the SQL converter calls it). Nothing is copied: parquet is read in place, and the small Synapse tables are read over JDBC.

Use, in a notebook on the cluster:
    %run ./crna_tables            (or: import crna_tables as T)
    T.register_all(spark, dbutils)                  # all 26 tables the weekly run needs
    T.register_all(spark, dbutils, only=['DIM.Subscribers', 'Cleeng.TransactionReport'])
    T.summary(spark)                                # rows and columns of every registered view
    spark.sql("select count(*) from dim_subscribers").show()

Fill in the three places marked FILL before the first run. Never put passwords in this file: they come from a secret scope.
"""
import re

# ------------------------------------------------------------------------------------------------ FILL: where the data is
PARQUET = {                                   # table -> parquet folder (refreshed daily)
    'DIM.Subscribers': 'dbfs:/mnt/dimsubscriber/parquet/ALL/DIMSubscriber',
    'dbviews.ViewerSessions': None,           # FILL: the folder of your ViewerSessions parquet, e.g. dbfs:/mnt/.../ViewerSessions
    # add any other table you already hold as parquet:  'DIM.Customer': 'dbfs:/mnt/.../DIMCustomer',
}
SECRET_SCOPE = 'crna'                         # FILL: the Databricks secret scope that holds the Synapse login
SECRET_KEYS = dict(url='synapse-jdbc-url', user='synapse-user', password='synapse-password')   # FILL: the three key names
# personal columns are never read (project rule: internal IDs only). File 49 returns a 'phone' column: it will be absent.
PII_COLUMNS = {'email', 'phone', 'mobile', 'msisdn', 'phone_number', 'email_address'}

# ------------------------------------------------------------------------------------------------ the 28 tables
TABLES = [
    'dbviews.ViewerSessions',
    'DIM.Subscribers', 'DIM.Customer', 'DIM.EntertainmentSession', 'DIM.ViewerSessionsSummary', 'DIM.ViewerSessions',
    'DIM.Apple_Console_ExchangeRate', 'DIM.MultiConcurrency_WeeklyReport', 'DIM.InsiderCRM_Events', 'DIM.churn_cohort_v2',
    'DIM.target_base_ids_v1', 'DIM.target_base_ids_v2',
    'Cleeng.TransactionReport', 'Cleeng.SubscriptionReport', 'Cleeng.stgSubscriptionReport', 'Cleeng.stg_tod_ifrs',
    'Cleeng.Apple_Subs_Aggr_Revenu', 'Cleeng.Google_Subs_Aggr_Revenu',
    'Conviva.exits_before_video_start_by_device_name', 'Conviva.exits_before_video_start_by_device_os', 'Conviva.exits_before_video_start_daily',
    'Conviva.rebuffering_ratio_by_device_name', 'Conviva.rebuffering_ratio_by_device_os', 'Conviva.rebuffering_ratio_daily',
    'Conviva.Video_start_time_by_device_name', 'Conviva.Video_start_time_by_device_os', 'Conviva.Video_start_time_daily',
    'Conviva.ViewerSessions',
]
OPTIONAL = {'DIM.ViewerSessions', 'Conviva.ViewerSessions'}     # read by one optional file each (45 and 20): skipped unless asked


def view_name(table):
    """'DIM.Subscribers' -> 'dim_subscribers'"""
    s, t = re.sub(r'[\[\]]', '', table).split('.')
    return f'{s}_{t}'.lower()


_ALIAS = {view_name(t): t for t in TABLES}
# the SQL's references: DIM.Subscribers, [dbviews].[ViewerSessions], dbviews.viewersessions ... (any case, brackets or not)
_REF = re.compile(r'(?<![\w.\]\[])\[?(' + '|'.join(sorted({t.split('.')[0] for t in TABLES}, key=len, reverse=True)) +
                  r')\]?\s*\.\s*\[?(\w+)\]?', re.I)


def rewrite_names(sql):
    """the SQL with every known schema.table replaced by its view name; other names (temp tables, columns, aliases) are left alone"""
    def sub(m):
        v = f'{m.group(1)}_{m.group(2)}'.lower()
        return v if v in _ALIAS else m.group(0)
    return _REF.sub(sub, sql)


# ------------------------------------------------------------------------------------------------ reading
def _jdbc(spark, dbutils):
    g = lambda k: dbutils.secrets.get(SECRET_SCOPE, SECRET_KEYS[k])
    return dict(url=g('url'), user=g('user'), password=g('password'))


def _safe_columns(spark, J, table):
    """the table's columns without the personal ones, from Synapse's catalogue (no 'select *' on tables with personal data)"""
    s, t = table.split('.')
    q = (f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{s}' AND TABLE_NAME = '{t}' ORDER BY ORDINAL_POSITION")
    cols = [r[0] for r in spark.read.format('jdbc').options(**J, query=q).load().collect()]
    if not cols:   # names are matched case-insensitively
        q = q.replace(f"= '{s}'", f"= '{s}' COLLATE Latin1_General_CI_AS").replace(f"= '{t}'", f"= '{t}' COLLATE Latin1_General_CI_AS")
        cols = [r[0] for r in spark.read.format('jdbc').options(**J, query=q).load().collect()]
    if not cols: raise RuntimeError(f'{table}: not found in Synapse (INFORMATION_SCHEMA has no columns for it)')
    return [c for c in cols if c.lower() not in PII_COLUMNS]


def _read_parquet(spark, path):
    df = spark.read.parquet(path)
    return df.drop(*[c for c in df.columns if c.lower() in PII_COLUMNS])


def _read_jdbc(spark, dbutils, table):
    J = _jdbc(spark, dbutils)
    cols = ', '.join(f'[{c}]' for c in _safe_columns(spark, J, table))
    s, t = table.split('.')
    return (spark.read.format('jdbc').options(**J, query=f'SELECT {cols} FROM [{s}].[{t}]', fetchsize='10000').load())


def register_all(spark, dbutils=None, only=None, include_optional=False, cache_small=True):
    """register the tables as temp views; returns {table: source}"""
    want = [t for t in TABLES if (only is None or t in only) and (include_optional or only or t not in OPTIONAL)]
    out = {}
    for t in want:
        p = PARQUET.get(t)
        if t in PARQUET and not p:
            raise ValueError(f'{t}: it is listed in PARQUET but has no path: fill it in crna_tables.py (reading it over JDBC would be far too slow)')
        if p: df, src = _read_parquet(spark, p), 'parquet'
        else:
            if dbutils is None: raise ValueError(f'{t}: needs dbutils for the Synapse login (secret scope {SECRET_SCOPE})')
            df, src = _read_jdbc(spark, dbutils, t), 'jdbc'
            if cache_small: df = df.cache()
        df.createOrReplaceTempView(view_name(t))
        out[t] = src
        print(f'{t:50s} -> {view_name(t):45s} {src}')
    return out


def summary(spark, only=None):
    """rows and column count of every registered view (runs a count on each: use after register_all)"""
    for t in TABLES:
        if only and t not in only: continue
        v = view_name(t)
        if spark.catalog.tableExists(v):
            print(f'{v:48s} {spark.table(v).count():>14,} rows  {len(spark.table(v).columns):>3} columns')


def newest(spark, table, column):
    """the latest value of a date column: the daily parquet refresh check (compare with the week's Saturday before a run)"""
    return spark.sql(f'select max({column}) from {view_name(table)}').collect()[0][0]
