"""crna_job_lib.py : what every task of the C-RNA weekly Databricks job shares.

The job runs the handover pipeline (pipeline/run_week_all.py) unchanged. Each task:
    1. makes sure a local working copy of the project is on the driver's disk (/local_disk0/crna/project), copied from the Volume;
    2. runs some of run_week_all.py's 16 steps with --only, in the project's own Python environment (a venv);
    3. copies what those steps wrote back to the Volume, so a later task, a repair run or next week can pick it up.

Why a local copy: the kit writes into its own folders (kit/out, kit/inputs) and python-pptx and LibreOffice write zip files,
which Volumes do not handle well when written in place. Finished files are copied to the Volume in one go.

Volume layout (VOLUME_ROOT, e.g. /Volumes/<catalog>/<schema>/crna):
    project/                        the slim handover package (see tools/make_volume_package.ps1)
        pipeline/ kit/C-RNA_offline_kit/ sql/tools/ design/ models/
        data/<N>_Output/            the week's 79 exports + _run_log.csv (from Synapse today, from Spark later)
        data/side_inputs/<N>/       Finance's revenue workbook (and the budget workbook in a new year)
        decks/<N>/                  the six delivered files of each week (last week's are this week's layout)
        pipeline/state/<N>/         lin.pptx, ec.pptx and the other step files of each week
    models/chronos-2/               the Chronos-2 weights, amazon/chronos-2 (needed from W50: only W44, W45, W48, W49 have cached
                                    forecasts); get_chronos_weights() downloads them once
    runs/<N>/                       logs, QA output, parity reports and the manifest of each run
    outputs/<N>/                    the six files handed to the readers
"""
import datetime as dt, hashlib, json, os, re, shutil, subprocess, sys, time
from pathlib import Path

LOCAL = Path(os.environ.get('CRNA_LOCAL', '/local_disk0/crna'))
VENV = Path(os.environ.get('CRNA_VENV', '/local_disk0/crna_venv'))
VENV_PY = VENV / 'bin' / 'python'
DECKS = (('wp', 'Weekly Performance'), ('es', 'Executive Summary'), ('bb', 'Weekly Blue Book'))
STEPS = ['stage', 'winback', 'chronos', 'pack', 'mi', 'linear', 'ec', 'wp', 'es', 'mimap', 'plog', 'words', 'bb', 'qa', 'pdf', 'publish']

# folders of the project copied to the driver (code and static inputs); the week's data is added by stage_local()
STATIC = ['pipeline', 'kit/C-RNA_offline_kit', 'sql/tools', 'design', 'models']
# never copied: other weeks' run state, the kit's export folder (the stage step refills it), logs, caches and backups.
# kit/out IS copied: the kit builds each week's draft decks on top of last week's (out/C-RNA - <week> - Weekly Performance draft v6.pptx)
SKIP_DIRS = {'pipeline/state', 'kit/C-RNA_offline_kit/inputs/exports', 'kit/C-RNA_offline_kit/out/logs', 'kit/C-RNA_offline_kit/notebooks',
             'kit/C-RNA_offline_kit/beta2/.cache', 'design/thumbnails', 'design/wireframes'}
SKIP_NAMES = re.compile(r'(__pycache__|\.pytest_cache|\.git|crna-env|\.venv|\.backup|\.bak$|_Backup$|\.pyc$)', re.I)


# ------------------------------------------------------------------------------------------------------------ weeks
def week_dates(label, year):
    """('W48', 2026) -> (Sun 22 Nov, Sat 28 Nov): week n's Saturday is day 7n-6 to 7n of the year (the pipeline's own rule)"""
    n = int(label.upper().lstrip('W'))
    jan1 = dt.date(year, 1, 1)
    sat1 = jan1 + dt.timedelta((5 - jan1.weekday()) % 7)
    we = sat1 + dt.timedelta(7 * (n - 1))
    return we - dt.timedelta(6), we


def week_of_saturday(sat):
    return f'W{(sat.timetuple().tm_yday + 6) // 7:02d}', sat.year


def latest_complete_week(today=None):
    """the last week whose Saturday is over: on Sunday 6 Dec 2026 that is W49 (29 Nov to 5 Dec)"""
    today = today or dt.date.today()
    back = (today.weekday() - 5) % 7 or 7
    return week_of_saturday(today - dt.timedelta(back))


def previous_week(label, year):
    return week_of_saturday(week_dates(label, year)[1] - dt.timedelta(7))


# ------------------------------------------------------------------------------------------------------------ the run
class Run:
    def __init__(s, volume_root, week='auto', year='', layout_week='', decks_dir=''):
        s.vol = Path(volume_root.rstrip('/'))
        if not week or week.lower() == 'auto':
            s.N, s.year = latest_complete_week()
        else:
            s.N = week.upper()
            s.year = int(year) if str(year).strip() else week_of_saturday(dt.date.today())[1]
        s.ws, s.we = week_dates(s.N, s.year)
        s.PL = layout_week.upper() if layout_week else previous_week(s.N, s.year)[0]
        s.vproj, s.lproj = s.vol / 'project', LOCAL / 'project'
        s.decks_dir = decks_dir.strip()                                   # a rebuild check publishes here, not into decks/<N>
        s.vruns = s.vol / 'runs' / s.N
        s.vruns.mkdir(parents=True, exist_ok=True)

    def __repr__(s):
        return f'C-RNA {s.N} {s.year} ({s.ws:%a %d %b} to {s.we:%a %d %b %Y}), layout {s.PL}'

    # where things are
    def v(s, *p): return s.vproj.joinpath(*p)
    def l(s, *p): return s.lproj.joinpath(*p)
    def kit(s, *p, local=True): return (s.lproj if local else s.vproj).joinpath('kit', 'C-RNA_offline_kit', *p)
    def local_decks(s): return Path(s.decks_dir) if s.decks_dir.startswith('/') else (LOCAL / s.decks_dir if s.decks_dir else s.l('decks', s.N))

    def prev_decks(s, local=False):
        base = s.l('decks', s.PL) if local else s.v('decks', s.PL)
        return {k: base / f'C-RNA {s.PL} {name}.pptx' for k, name in DECKS}


DEFAULTS = dict(volume_root='/Volumes/main/crna/crna', week='auto', sql_mode='exports', chronos='auto',
                allow_qa_problems='false', allow_differences='false', spark_files='26:auto', spark_source='synapse')
PARAMS = ['volume_root', 'week', 'year', 'layout_week', 'decks_dir', 'sql_mode', 'chronos', 'allow_qa_problems', 'allow_differences']


def job_run(dbutils, extra=(), resolved=True):
    """the Run of a notebook task. Job parameters arrive as widgets. The week, year and layout week come from the prepare task
    (its task values), so every task builds the same week even if the run goes past midnight on a Saturday. Job parameters
    win over task parameters of the same name in Databricks, which is why the resolved week is not passed as a parameter."""
    for n in PARAMS + list(extra):
        dbutils.widgets.text(n, DEFAULTS.get(n, ''))
    P = {n: dbutils.widgets.get(n).strip() for n in PARAMS + list(extra)}
    if resolved:
        tv = lambda k: dbutils.jobs.taskValues.get(taskKey='prepare', key=k, default=P[k], debugValue=P[k])
        P['week'], P['year'], P['layout_week'] = tv('week'), tv('year'), tv('layout_week')
    return Run(P['volume_root'], P['week'], P['year'], P['layout_week'], P['decks_dir']), P


# ------------------------------------------------------------------------------------------------------------ copying
def _copy_tree(src, dst, rel_base, skip_dirs=SKIP_DIRS):
    """copy src into dst, leaving out SKIP_DIRS (relative to the project root) and SKIP_NAMES; unchanged files are not copied"""
    n = 0
    for root, dirs, files in os.walk(src):
        rel = Path(root).relative_to(rel_base).as_posix()
        dirs[:] = [d for d in dirs if f'{rel}/{d}'.lstrip('./') not in skip_dirs and not SKIP_NAMES.search(d)]
        for f in files:
            if SKIP_NAMES.search(f): continue
            n += copy_if_changed(Path(root) / f, Path(dst) / Path(root).relative_to(src) / f)
    return n


def copy_if_changed(a, b):
    a, b = Path(a), Path(b)
    if b.exists() and b.stat().st_size == a.stat().st_size and int(b.stat().st_mtime) >= int(a.stat().st_mtime):
        return 0
    b.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(a, b)
    return 1


def copy_dir(a, b):
    a = Path(a)
    if not a.exists(): return 0
    return sum(copy_if_changed(f, Path(b) / f.relative_to(a)) for f in a.rglob('*') if f.is_file())


def stage_local(r, exports_needed=True):
    """the local working copy: code and static inputs, plus this week's data and last week's layout files. Safe to call twice."""
    t0 = time.time(); n = 0
    for d in STATIC:
        if r.v(d).exists(): n += _copy_tree(r.v(d), r.l(d), r.vproj)
    finance_from_last_week(r)
    week_data = [('data', f'{r.N}_Output'), ('data', 'side_inputs', r.N), ('decks', r.PL), ('pipeline', 'state', r.PL),
                 ('pipeline', 'state', r.N)]                              # this week's own state too: a repair run starts where it stopped
    for p in week_data:
        n += copy_dir(r.v(*p), r.l(*p))
    # the kit reads the week's B5 to B10 and 4K sets from inputs/b5b8 (on Windows they were copied there by hand)
    b58 = r.kit('inputs', 'b5b8'); b58.mkdir(parents=True, exist_ok=True)
    for f in r.l('data', f'{r.N}_Output').glob('*.json'):
        if re.match(r'(b5|b6|b7|b8|b9|b10|k4c)_.*_' + r.N + r'(_v\d+)?\.json$', f.name): n += copy_if_changed(f, b58 / f.name)
    if exports_needed and not any(r.l('data', f'{r.N}_Output').glob('*.json')):
        raise RuntimeError(f'no exports in {r.v("data", f"{r.N}_Output")}: the SQL stage has not written this week yet')
    trim_late_rows(r)
    prepare_settings(r)
    # Finance's workbooks: the cluster copy must hold exactly what the mount holds (a replaced workbook must not linger here)
    for sub in ('revenue', 'budget'):
        vm, lo = r.kit('inputs', 'addons', sub, local=False), r.kit('inputs', 'addons', sub)
        if vm.exists() and lo.exists():
            keep = {f.name for f in vm.iterdir()}
            for f in lo.iterdir():
                if f.is_file() and f.name not in keep: f.unlink(); print(f'removed from the cluster copy (no longer on the mount): {sub}/{f.name}')
        print(f'Finance {sub} files:', ', '.join(sorted(f.name for f in vm.glob('*.xls*'))) if vm.exists() else 'none')
    for d in ('tmp', 'logs'): (LOCAL / d).mkdir(parents=True, exist_ok=True)
    print(f'local copy ready: {n} files copied in {time.time() - t0:.0f}s -> {r.lproj}')
    return n


# result sets read with no date limit (file 05 section 10: SELECT * FROM Conviva.*). Run on time they end on the week;
# run late they hold later weeks, and the kit stops ("Conviva: the last week is not this week"). The local copy is cut to the week;
# the export on the mount stays as the SQL returned it.
UNBOUNDED_SETS = set(range(110, 119))


def trim_late_rows(r, sets=UNBOUNDED_SETS):
    ws, we = r.ws.isoformat(), r.we.isoformat()
    limit = {'date': we, 'day': we, 'week_start': ws, 'week': ws}
    total = 0
    for f in sorted(r.l('data', f'{r.N}_Output').glob('*.json')):
        try:
            doc = json.load(open(f, encoding='utf-8'))
        except Exception:
            continue
        if not isinstance(doc, list): continue
        cut = 0
        for rs in doc:
            if not (isinstance(rs, dict) and rs.get('data') and rs.get('schema')): continue
            if rs['data'][0][0] not in sets and str(rs['data'][0][0]) not in {str(x) for x in sets}: continue
            cols = [c['columnName'].lower() for c in rs['schema']]
            k = next((c for c in cols if c in limit), None)
            if k is None: continue
            i, lim = cols.index(k), limit[k]
            keep = [row for row in rs['data'] if row[i] is None or str(row[i])[:10] <= lim]
            cut += len(rs['data']) - len(keep)
            rs['data'] = keep
        if cut:
            json.dump(doc, open(f, 'w', encoding='utf-8'), ensure_ascii=False)
            print(f'{f.name}: {cut} rows after {r.N} left out (Conviva tables are read whole; this week ends {we})')
            total += cut
    return total


def finance_from_last_week(r):
    """Finance's workbooks for the week are read from data/side_inputs/<week>/. When that folder has none, last week's are
    copied in (said loudly): the build then shows Finance's figures as of last week's workbook."""
    here, prev = r.v('data', 'side_inputs', r.N), r.v('data', 'side_inputs', r.PL)
    if here.exists() and any(here.glob('*.xls*')):
        print(f'Finance workbooks for {r.N}:', ', '.join(sorted(f.name for f in here.glob('*.xls*'))))
        return
    got = sorted(prev.glob('*.xls*')) if prev.exists() else []
    if not got:
        print(f'NOTE: no Finance workbooks in {here} nor in {prev}: the kit uses the newest it finds in its addons folders'); return
    here.mkdir(parents=True, exist_ok=True)
    for f in got: shutil.copyfile(f, here / f.name)
    print(f'NOTE: no Finance workbooks for {r.N} in {here}: copied last week\'s ({", ".join(f.name for f in got)}). '
          f'If Finance sent new ones, put them in that folder instead and run this cell again.')


def prepare_settings(r):
    """settings/<week>.json, made the kit's own way (run_week.settings: from the latest week's file) before the kit runs, but without
    RNA_FIN_OVERRIDE: a Finance correction belongs to the week it was made for, and carried on it would put last week's figure on
    this week's pages. Only when the file is made: a correction set for this week (cell 7b) is kept."""
    p = r.kit('settings', f'{r.N}.json')
    if p.exists(): return
    res = subprocess.run([sys.executable, '-c', f"import run_week as K; K.settings('{r.N}')"], cwd=str(r.kit()),
                         capture_output=True, text=True)
    print(res.stdout.strip()[-600:])
    if not p.exists():                                                   # the kit's function could not be called: the same steps here
        print('note: run_week.settings not callable here (' + res.stderr.strip()[-300:] + '): made by the same rule')
        def week_end(f):
            m = re.search(r'Sat (\d{1,2}) (\w{3}) (\d{4})', json.loads(f.read_text(encoding='utf-8')).get('week', ''))
            return dt.datetime.strptime(' '.join(m.groups()), '%d %b %Y').date() if m else dt.date.min
        prev = sorted(r.kit('settings').glob('W*.json'), key=week_end)
        if not prev: raise RuntimeError(f'no settings to make {r.N}.json from in {r.kit("settings")}')
        src = prev[-1]; pw = src.stem
        txt = re.sub(rf'(?<![A-Za-z]){pw}(?![0-9])', r.N, src.read_text(encoding='utf-8')).replace(pw.lower(), r.N.lower())
        S = json.loads(txt)
        ws, we = r.ws, r.we
        S['week'] = f"{r.N} (Sun {ws.day}{' ' + ws.strftime('%b') if ws.month != we.month else ''}{' ' + str(ws.year) if ws.year != we.year else ''} to Sat {we.day} {we:%b %Y})"
        S['notes'] = [f'{r.N} settings made from {pw}: check the add-on files named below before the build.']
        p.write_text(json.dumps(S, indent=1, ensure_ascii=False), encoding='utf-8')
    S = json.loads(p.read_text(encoding='utf-8'))
    ov = S.get('env', {}).pop('RNA_FIN_OVERRIDE', None)
    if ov:
        p.write_text(json.dumps(S, indent=1, ensure_ascii=False), encoding='utf-8')
        print(f'last week\'s Finance correction ({ov}) not carried into {r.N}: this week uses Finance\'s workbook as it is')
    copy_if_changed(p, r.kit('settings', f'{r.N}.json', local=False))


# ------------------------------------------------------------------------------------------------------------ after the kit
def pack_checks(r, text='', since=None):
    """the kit's own checks after pack: the 'N of M checks pass' line and every FAIL line, from the output and the week's kit logs
    written since `since` (a time.time()); with no `since`, the newest kit log of the week that holds the checks"""
    lines = text.splitlines()
    d = r.kit('out', 'logs')
    logs = sorted(d.glob(f'*{r.N}*.log'), key=lambda f: f.stat().st_mtime) if d.exists() else []
    if since is not None:
        logs = [f for f in logs if f.stat().st_mtime >= since - 5]
    else:
        logs = [f for f in logs if 'checks pass' in f.read_text(encoding='utf-8', errors='replace')][-1:]
    for f in logs: lines += f.read_text(encoding='utf-8', errors='replace').splitlines()
    summary = [l.strip() for l in lines if 'checks pass' in l][-1:]
    fails = list(dict.fromkeys(l.strip() for l in lines if re.search(r'\bFAIL\b', l) and 'colour' not in l.lower()))
    return summary, fails


def d2c_block_value(fails):
    """the D2C block total named by the Finance check (QAR millions), e.g. 15.63 from '... forecast line [15.63M]'"""
    for l in fails:
        m = re.search(r'D2C total revenue block.*?\[\s*([\d.]+)\s*M\s*\]', l)
        if m: return float(m.group(1))
    return None


def set_fin_override(r, value):
    """this week's settings: RNA_FIN_OVERRIDE='d2c=<value>' (the D2C summary line set to Finance's own D2C block), on the cluster and the mount"""
    for p in (r.kit('settings', f'{r.N}.json'), r.kit('settings', f'{r.N}.json', local=False)):
        S = json.loads(p.read_text(encoding='utf-8'))
        S.setdefault('env', {})['RNA_FIN_OVERRIDE'] = f'd2c={value}'
        p.write_text(json.dumps(S, indent=1, ensure_ascii=False), encoding='utf-8')
    print(f'{r.N}: RNA_FIN_OVERRIDE = d2c={value} (in settings/{r.N}.json)')


def qa_lines(text):
    """QA's slide lines, split into headline-length notes (look at the slide) and the rest (stop and check). A problem QA counts
    but prints without a slide number goes with the rest."""
    ls = [l.strip() for l in text.splitlines() if re.match(r'\s*slide \d+:', l)]
    notes, other = [l for l in ls if 'headline needs' in l], [l for l in ls if 'headline needs' not in l]
    counted = sum(int(m.group(1)) for m in re.finditer(r'^\s*(\d+) problems?\s*$', text, re.M))
    if counted > len(ls): other.append(f'{counted - len(ls)} problem(s) counted by QA without a slide line: see the QA output above')
    return notes, other


# ------------------------------------------------------------------------------------------------------------ one build at a time
def build_lock(r, take=True):
    """the cluster's working copy serves one week's build at a time: cell 6 takes it, cell 11 gives it back"""
    f = LOCAL / 'build_in_progress.txt'
    if not take:
        if f.exists() and f.read_text().split()[0] == r.N: f.unlink()
        return
    if f.exists():
        wk, t = f.read_text().split()[:2]
        age = time.time() - float(t)
        if wk != r.N and age < 8 * 3600:
            raise RuntimeError(f'the {wk} build is still using this cluster (started {age / 60:.0f} min ago): finish it (its cell 11) '
                               f'before building {r.N}. If that build was abandoned, delete {f} and run this cell again.')
    LOCAL.mkdir(parents=True, exist_ok=True); f.write_text(f'{r.N} {time.time()}')


def sync_back(r):
    """what the steps wrote, back to the Volume (each is small or written once, so plain copies are safe)"""
    if r.decks_dir:                                   # a rebuild check never overwrites the delivered week's files on the Volume
        n = copy_dir(r.l('pipeline', 'state', r.N), r.vruns / 'check_state')
        n += copy_dir(r.local_decks(), r.vruns / 'check')
    else:
        n = copy_dir(r.l('pipeline', 'state', r.N), r.v('pipeline', 'state', r.N))
        n += copy_dir(r.local_decks(), r.v('decks', r.N))
        for p in (('settings', f'{r.N}.json'), ('beta2', 'cache', f'chronos_{r.N}.json'),       # next week starts from these
                  ('inputs', 'addons', 'winback', f'winback_estimator_{r.N.lower()}.json')):
            if r.kit(*p).exists(): n += copy_if_changed(r.kit(*p), r.kit(*p, local=False))
        if r.kit('out').exists():                         # the kit's drafts of this week: next week's kit builds on them
            for f in r.kit('out').iterdir():
                if f.is_file() and re.search(rf'(?<![0-9A-Za-z]){r.N}(?![0-9])', f.name):
                    n += copy_if_changed(f, r.kit('out', f.name, local=False))
    n += copy_dir(r.kit('out', 'logs'), r.vruns / 'kit_logs')
    n += copy_dir(LOCAL / 'logs', r.vruns / 'logs')
    print(f'synced {n} files to the Volume')
    return n


# ------------------------------------------------------------------------------------------------------------ Python env
def ensure_venv(vol, log=print):
    """the project's own Python (the kit pins its packages; Databricks' own Python is left alone). Made once per cluster."""
    if VENV_PY.exists() and (VENV / '.crna_ok').exists():
        return VENV_PY
    req = Path(vol) / 'env' / 'requirements-databricks.txt'
    if not req.exists(): raise FileNotFoundError(f'{req} is missing: upload env/requirements-databricks.txt from the workflow folder')
    if VENV.exists(): shutil.rmtree(VENV)                                 # a half-made venv from an earlier try
    r = subprocess.run([sys.executable, '-m', 'venv', str(VENV)], capture_output=True, text=True)
    if r.returncode != 0:                     # Databricks' Python has no ensurepip, so 'venv' cannot add pip: use virtualenv
        subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', 'virtualenv'], check=True)
        if VENV.exists(): shutil.rmtree(VENV)
        subprocess.run([sys.executable, '-m', 'virtualenv', str(VENV)], check=True)
    pip = [str(VENV_PY), '-m', 'pip', 'install', '--disable-pip-version-check', '-q']
    subprocess.run(pip + ['--upgrade', 'pip', 'wheel'], check=True)
    torch_idx = ['--extra-index-url', 'https://download.pytorch.org/whl/cpu']
    r = subprocess.run(pip + ['-r', str(req)] + torch_idx, capture_output=True, text=True)
    if r.returncode != 0:
        # a pin with no wheel for this cluster's Python: install the nearest versions, and say so (the W48 parity run is the test)
        log('pinned install failed, installing the nearest versions instead:\n' + r.stderr[-2000:])
        loose = Path(LOCAL / 'requirements-loose.txt'); LOCAL.mkdir(parents=True, exist_ok=True)
        loose.write_text('\n'.join(re.sub(r'[=<>~!]=.*', '', x).strip() for x in req.read_text().splitlines()
                                   if x.strip() and not x.lstrip().startswith('#')))
        subprocess.run(pip + ['-r', str(loose)] + torch_idx, check=True)
    frozen = subprocess.run([str(VENV_PY), '-m', 'pip', 'freeze'], capture_output=True, text=True).stdout
    (VENV / '.crna_ok').write_text(frozen)
    log(f'Python environment ready: {VENV_PY}')
    return VENV_PY


def versions_used():
    return (VENV / '.crna_ok').read_text() if (VENV / '.crna_ok').exists() else ''


# ------------------------------------------------------------------------------------------------------------ running steps
def env_for(r):
    e = dict(os.environ)
    e.update({'CRNA_HOME': str(r.lproj), 'TMPDIR': str(LOCAL / 'tmp'), 'MPLBACKEND': 'Agg', 'PYTHONUTF8': '1',
              'PYTHONIOENCODING': 'utf-8', 'CRNA_PDF_PARALLEL': os.environ.get('CRNA_PDF_PARALLEL', '3'),
              'HOME': str(LOCAL / 'home')})                              # LibreOffice wants a writable home
    (LOCAL / 'home').mkdir(parents=True, exist_ok=True)
    w = r.vol / 'models' / 'chronos-2'
    if w.exists():                                    # the weights read from the cluster's own disk (the mount cannot map files)
        lw = LOCAL / 'models' / 'chronos-2'
        copy_dir(w, lw)
        e['CHRONOS2_DIR'] = str(lw)
    for k in ('PYSPARK_PYTHON', 'PYTHONPATH', 'VIRTUAL_ENV'): e.pop(k, None)     # Databricks' own settings would leak into the venv
    return e


def run_steps(r, steps, chronos='auto', task='steps'):
    """run_week_all.py <N> --only <steps>; the output is printed as it comes and kept in runs/<N>/logs/<task>.log"""
    steps = [s for s in steps if s in STEPS]
    if chronos == 'skip': steps = [s for s in steps if s != 'chronos']
    if not steps: print('nothing to run'); return ''
    cmd = [str(VENV_PY), str(r.l('pipeline', 'run_week_all.py')), r.N, '--year', str(r.year), '--only', *steps]
    if r.PL != previous_week(r.N, r.year)[0]: cmd += ['--layout-week', r.PL]
    if r.decks_dir: cmd += ['--decks-dir', str(r.local_decks())]
    print('$', ' '.join(cmd), flush=True)
    logf = LOCAL / 'logs' / f'{task}.log'; logf.parent.mkdir(parents=True, exist_ok=True)
    out = []
    t0 = time.time()
    with open(logf, 'a', encoding='utf-8') as fh:
        fh.write(f'\n==== {dt.datetime.now():%Y-%m-%d %H:%M:%S} {" ".join(cmd)}\n')
        p = subprocess.Popen(cmd, cwd=str(r.l('pipeline')), env=env_for(r), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        for line in p.stdout:
            print(line, end='', flush=True); fh.write(line); out.append(line)
        p.wait()
    text = ''.join(out)
    if p.returncode != 0:
        sync_back(r)                                                      # keep what was done, for the repair run
        raise RuntimeError(f'run_week_all.py {r.N} --only {" ".join(steps)} failed ({p.returncode}) after {time.time() - t0:.0f}s: '
                           f'see the output above and {r.vruns / "logs" / logf.name}')
    return text


def qa_problems(text):
    """the decks whose QA line does not start with '0 problems' (run_week_all.py's qa step only prints them)"""
    bad = {}
    for m in re.finditer(r'^\s+(wp|es|bb): (.*)$', text, re.M):
        if not m.group(2).startswith('0 problems'): bad[m.group(1)] = m.group(2)
    return bad


# ------------------------------------------------------------------------------------------------------------ checks
def expected_exports(r):
    """this week's export names: last week's names with the week label changed (the set is the same every week)"""
    prev = r.v('data', f'{r.PL}_Output')
    if not prev.exists(): return None
    return sorted(f.name.replace(r.PL, r.N) for f in prev.glob('*.json'))


def check_exports(r, min_files=79):
    """the week's exports are all there and the SQL run log has no failures. Returns a report; raises if they are not."""
    d = r.v('data', f'{r.N}_Output')
    have = sorted(f.name for f in d.glob('*.json')) if d.exists() else []
    want = expected_exports(r) if r.PL != r.N else None
    missing = sorted(set(want) - set(have)) if want else []
    problems = []
    if len(have) < min_files: problems.append(f'{len(have)} JSON files in {d} (expected {min_files})')
    if missing: problems.append(f'missing: {missing}')
    log = d / '_run_log.csv'
    if log.exists():
        import csv
        latest = {}                                       # the log keeps every attempt, in run order: the last one counts
        for x in csv.DictReader(open(log, encoding='utf-8')): latest[x.get('file')] = x.get('status')
        failed = [f'{f}: {s}' for f, s in latest.items() if s not in ('ok', '', None)]
        if failed: problems.append(f'SQL run log reports failures: {failed}')
    empty = [f.name for f in d.glob('*.json') if f.stat().st_size < 20] if d.exists() else []
    if empty: problems.append(f'empty files: {empty}')
    report = dict(folder=str(d), files=len(have), missing=missing, problems=problems)
    (r.vruns / 'exports_check.json').write_text(json.dumps(report, indent=1))
    if problems: raise RuntimeError('exports not ready:\n  ' + '\n  '.join(problems))
    print(f'{len(have)} exports present, none missing, SQL run log clean')
    return report


def revenue_sheet_ok(r):
    """Finance's revenue workbook has the sheet for the week's month ("Target Dec 2026" for W49): None if it cannot be checked"""
    sheet = f'Target {r.we:%b %Y}'
    try:
        import openpyxl
    except ImportError:                                                   # the cluster's own Python has no openpyxl: ask the project venv
        py = Path('/local_disk0/crna_venv/bin/python')
        if not py.exists(): return None
        import subprocess
        books = [str(b) for b in list(r.v('data', 'side_inputs', r.N).glob('*.xlsx'))
                 + list(r.kit('inputs', 'addons', 'revenue', local=False).glob('*.xlsx')) if 'budget' not in b.name.lower()]
        code = ('import sys, openpyxl\nfor b in sys.argv[2:]:\n    try:\n        '
                'ok = sys.argv[1] in openpyxl.load_workbook(b, read_only=True).sheetnames\n    except Exception:\n        ok = False\n'
                '    if ok: print(b); break\n')
        out = subprocess.run([str(py), '-c', code, sheet, *books], capture_output=True, text=True).stdout.strip()
        return out or False
    books = list(r.v('data', 'side_inputs', r.N).glob('*.xlsx')) + list(r.kit('inputs', 'addons', 'revenue', local=False).glob('*.xlsx'))
    for b in books:
        if 'budget' in b.name.lower(): continue
        try:
            if sheet in openpyxl.load_workbook(b, read_only=True).sheetnames: return str(b)
        except Exception:
            pass
    return False


def sha256(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''): h.update(b)
    return h.hexdigest()


def get_chronos_weights(vol, repo='amazon/chronos-2'):
    """the Chronos-2 weights (Apache 2.0, about 0.5 GB), downloaded once from Hugging Face in the project's venv, kept in
    <vol>/models/chronos-2. Every later week's forecast step reads them from there (copied to the cluster's disk first)."""
    dst = Path(vol) / 'models' / 'chronos-2'
    if (dst / 'config.json').exists():
        print('already there:', dst, sorted(p.name for p in dst.iterdir())); return dst
    tmp = LOCAL / 'tmp' / 'chronos-2'; tmp.mkdir(parents=True, exist_ok=True)
    code = f"from huggingface_hub import snapshot_download; print(snapshot_download({repo!r}, local_dir={str(tmp)!r}))"
    res = subprocess.run([str(VENV_PY), '-c', code], capture_output=True, text=True)
    print(res.stdout[-500:], res.stderr[-1500:])
    if res.returncode != 0 or not (tmp / 'config.json').exists():
        raise RuntimeError('the download did not work (see above): the cluster may not reach huggingface.co. Copy the folder '
                           'chronos-2 from a PC that has it to <volume>/models/chronos-2 instead.')
    n = sum(copy_if_changed(f, dst / f.relative_to(tmp)) for f in tmp.rglob('*') if f.is_file() and '.cache' not in f.parts)
    print(f'{n} files -> {dst}:', sorted(p.name for p in dst.iterdir()))
    return dst
