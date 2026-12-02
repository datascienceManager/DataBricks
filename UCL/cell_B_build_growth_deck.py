%python
# =====================================================================================================
# CELL B - Build "UCL Growth vs TOD Platform 2025 vs 2026" PowerPoint from the CSVs written by cell A
#
# Inputs  (folder ppt_data_growth, written by cell A):
#   g_meta.csv     key, value                 -> ytd_2025_end, ytd_2026_end
#   g_totals.csv   yr, active_subs, ucl_viewers, ucl_minutes, tod_viewers, tod_minutes
#   g_markets.csv  yr, market, active_subs, ucl_viewers, ucl_minutes, tod_minutes
#   g_monthly.csv  yr, month, tod_minutes, ucl_minutes
#   (all TOD figures exclude World Cup viewing; active subscribers exclude World-Cup-only subscribers)
# Template: UCL_Growth_Deck_Template.pptx (upload it to the same folder as this notebook)
# Output  : UCL_Growth_vs_TOD_Platform_2025_vs_2026.pptx + validation_checks_growth.csv (same folder)
#
# Every number and sentence on the slides is calculated from the CSVs, so rerunning cells A and B
# refreshes the whole deck. 156 checks run before the deck is saved; the last slide reports them.
# =====================================================================================================
import os, sys, subprocess, builtins, copy, math, io, re, zipfile
round, max, min, sum, abs = builtins.round, builtins.max, builtins.min, builtins.sum, builtins.abs   # undo pyspark '*' import shadowing
for pkg, mod in [("python-pptx", "pptx")]:
    if not os.path.exists(f"/tmp/pylibs/{mod}"):
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--target", "/tmp/pylibs", pkg], check=True)
if "/tmp/pylibs" not in sys.path:
    sys.path.insert(0, "/tmp/pylibs")

import pandas as pd
from datetime import date
from lxml import etree
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.enum.chart import XL_CHART_TYPE
from pptx.dml.color import RGBColor
from pptx.oxml.ns import qn

# ---------------- 0. Paths: the folder of this notebook (override with UCL_GROWTH_BASE if needed) ----------------
def _notebook_dir():
    try:
        nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()   # noqa: F821
        return "/Workspace" + os.path.dirname(nb)
    except Exception:
        return None
BASE = os.environ.get("UCL_GROWTH_BASE") or _notebook_dir()
assert BASE, "Set UCL_GROWTH_BASE to the folder that holds this notebook"
DATA = os.path.join(BASE, "ppt_data_growth")
TEMPLATE = os.path.join(BASE, "UCL_Growth_Deck_Template.pptx")
OUT = os.path.join(BASE, "UCL_Growth_vs_TOD_Platform_2025_vs_2026.pptx")
CHECKS_OUT = os.path.join(BASE, "validation_checks_growth.csv")
VERSION = "V1.5"

# ---------------- 1. Read cell A outputs ----------------
rd = lambda n: pd.read_csv(os.path.join(DATA, f"{n}.csv"))
META, TOTL, MKTS, MONT = rd("g_meta"), rd("g_totals"), rd("g_markets"), rd("g_monthly")
E25 = str(META.loc[META.key == "ytd_2025_end", "value"].iloc[0]); E26 = str(META.loc[META.key == "ytd_2026_end", "value"].iloc[0])
D25, D26 = date.fromisoformat(E25), date.fromisoformat(E26)
END_TXT = f"{D26.day} {D26.strftime('%b')}"                                   # e.g. "28 Nov"
YTD_TXT = f"1 Jan to {END_TXT}"
MARKETS = ["Egypt", "Saudi Arabia", "UAE", "Algeria", "Morocco", "Kuwait", "Qatar", "Bahrain", "Jordan", "Iraq", "Lebanon", "Libya", "Tunisia", "Oman"]

def yrs(df, key=None):
    a = df[df.yr == 2025].set_index(key) if key else df[df.yr == 2025].iloc[0]
    b = df[df.yr == 2026].set_index(key) if key else df[df.yr == 2026].iloc[0]
    return a, b
T5, T6 = yrs(TOTL)
M5, M6 = yrs(MKTS, "market")
missing = [m for m in MARKETS if m not in M5.index or m not in M6.index]
assert not missing, f"Markets missing in g_markets.csv: {missing}"

# ---------------- 2. Metrics (exact values, then rounded to what the slides show) ----------------
def metrics(name, a, b):
    sub = (b.active_subs / a.active_subs - 1) * 100
    uv = (b.ucl_viewers / a.ucl_viewers - 1) * 100
    uh = (b.ucl_minutes / a.ucl_minutes - 1) * 100
    th = (b.tod_minutes / a.tod_minutes - 1) * 100
    p25, p26 = a.ucl_viewers / a.active_subs * 100, b.ucl_viewers / b.active_subs * 100
    v25, v26 = a.ucl_minutes / 60 / a.ucl_viewers, b.ucl_minutes / 60 / b.ucl_viewers
    s25, s26 = a.ucl_minutes / 60 / a.active_subs, b.ucl_minutes / 60 / b.active_subs
    uv, sub, uh, th = round(uv, 1), round(sub, 1), round(uh, 1), round(th, 1)          # growth rates as shown on the slides
    m = dict(name=name, uv=uv, sub=sub, giv=round(uv / sub, 2) if sub else float("nan"),
             riv=round((1 + uv / 100) / (1 + sub / 100), 3), uh=round(uh, 1), th=round(th, 1), gih=round(uh / th, 2) if th else float("nan"),
             rih=round((1 + uh / 100) / (1 + th / 100), 3), p25=round(p25, 1), p26=round(p26, 1), v25=round(v25, 2), v26=round(v26, 2),
             py=round((p26 / p25 - 1) * 100, 1), vy=round((v26 / v25 - 1) * 100, 1), s25=round(s25, 2), s26=round(s26, 2), sy=round((s26 / s25 - 1) * 100, 1),
             subs26=b.active_subs)
    m["drv"] = driver(m)
    return m
def driver(m):
    if m["uh"] < 0: return "Weaker UCL engagement"
    f = {"Subscriber base growth": math.log(1 + m["sub"] / 100), "UCL penetration": math.log(1 + m["py"] / 100), "Stronger UCL engagement": math.log(1 + m["vy"] / 100)}
    return max(f, key=f.get)
def seg(m):
    if m["rih"] >= 0.95 and m["riv"] >= 0.95: return "On par: reach and hours keep pace"
    if m["rih"] >= 0.95: return "Hours keep pace, reach lags"
    return "Reach and hours both lag"

TOT = metrics("TOD D2C total", T5, T6)
MKT = [metrics(n, M5.loc[n], M6.loc[n]) for n in MARKETS]
CAUTION = {m["name"] for m in MKT if m["p25"] > 100 or m["p26"] > 100}           # viewer and subscriber country differ
MONTHS = sorted(set(MONT[MONT.yr == 2026].month))
MON = [date(2026, k, 1).strftime("%b") for k in MONTHS]
mo = lambda y, c: [float(MONT[(MONT.yr == y) & (MONT.month == k)][c].sum()) / 60 for k in MONTHS]
T25, T26, U25, U26 = mo(2025, "tod_minutes"), mo(2026, "tod_minutes"), mo(2025, "ucl_minutes"), mo(2026, "ucl_minutes")
h = lambda r, c: float(r[c]) / 60
UV = (float(T5.ucl_viewers), float(T6.ucl_viewers)); UH = (h(T5, "ucl_minutes"), h(T6, "ucl_minutes"))
SB = (float(T5.active_subs), float(T6.active_subs)); TV = (float(T5.tod_viewers), float(T6.tod_viewers)); TH = (h(T5, "tod_minutes"), h(T6, "tod_minutes"))
g = lambda pair: (pair[1] / pair[0] - 1) * 100
TV_G = round(g(TV), 1)
RI_TV = round((1 + TOT["uv"] / 100) / (1 + TV_G / 100), 3)
SH = (UH[0] / TH[0] * 100, UH[1] / TH[1] * 100)                                 # UCL share of TOD hours
RCH = (UV[0] / TV[0] * 100, UV[1] / TV[1] * 100)                                # UCL reach of TOD viewers
THPV = (TH[0] / TV[0], TH[1] / TV[1]); THPV_G = round((THPV[1] / THPV[0] - 1) * 100, 1)

# ---------------- 3. Checks (on the rounded values the slides show) ----------------
CHK = []
def chk(group, desc, ok, detail=""): CHK.append((group, desc, bool(ok), detail))
for m in [TOT] + MKT:
    n = m["name"]
    chk("Relative Index (RI)", f"{n}: RI viewers = (1+UCL viewers)/(1+subs)", abs((1 + m['uv'] / 100) / (1 + m['sub'] / 100) - m['riv']) < 0.006)
    chk("Relative Index (RI)", f"{n}: RI hours = (1+UCL hours)/(1+TOD hours)", abs((1 + m['uh'] / 100) / (1 + m['th'] / 100) - m['rih']) < 0.006)
    chk("Growth Index (GI)", f"{n}: GI viewers = UCL % / subs %", abs(m['uv'] / m['sub'] - m['giv']) < 0.015)
    chk("Growth Index (GI)", f"{n}: GI hours = UCL hrs % / TOD hrs %", abs(m['uh'] / m['th'] - m['gih']) < 0.015)
    chk("Penetration & engagement change", f"{n}: penetration YoY = pen26/pen25", abs((m['p26'] / m['p25'] - 1) * 100 - m['py']) < 0.25)
    chk("Penetration & engagement change", f"{n}: hours/viewer YoY = hpv26/hpv25", abs((m['v26'] / m['v25'] - 1) * 100 - m['vy']) < 0.25)
    chk("Penetration & engagement change", f"{n}: hours/sub YoY = hps26/hps25", abs((m['s26'] / m['s25'] - 1) * 100 - m['sy']) < 0.3)
    chk("Per-subscriber identities", f"{n}: hours/sub = hours/viewer x penetration (both years)",
        abs(m['v25'] * m['p25'] / 100 - m['s25']) < 0.06 and abs(m['v26'] * m['p26'] / 100 - m['s26']) < 0.06)
    chk("Growth drivers", f"{n}: (1+subs)(1+pen)(1+hrs/viewer) = 1+UCL hours",
        abs((1 + m['sub'] / 100) * (1 + m['py'] / 100) * (1 + m['vy'] / 100) - (1 + m['uh'] / 100)) < 0.012)
    chk("Growth drivers", f"{n}: primary driver follows the stated rule", driver(m) == m["drv"])
chk("Totals & overall consistency", "Monthly TOD hours add up to the YTD totals (2025 / 2026)", abs(sum(T25) - TH[0]) < 1e4 and abs(sum(T26) - TH[1]) < 1e4)
chk("Totals & overall consistency", "Monthly UCL hours add up to the YTD totals (2025 / 2026)", abs(sum(U25) - UH[0]) < 1e4 and abs(sum(U26) - UH[1]) < 1e4)
chk("Totals & overall consistency", "UCL viewers and hours are within the TOD totals (both years)",
    UV[0] <= TV[0] and UV[1] <= TV[1] and UH[0] <= TH[0] and UH[1] <= TH[1])
chk("Totals & overall consistency", "Overall penetration = UCL viewers / active subscribers", abs(UV[0] / SB[0] * 100 - TOT['p25']) < 0.1 and abs(UV[1] / SB[1] * 100 - TOT['p26']) < 0.1)
chk("Totals & overall consistency", "UCL share of TOD hours recomputed from totals", abs(SH[0] - UH[0] / TH[0] * 100) < 1e-9 and abs(SH[1] - UH[1] / TH[1] * 100) < 1e-9)
chk("Totals & overall consistency", "Overall RI hours / viewers match totals",
    abs((UH[1] / UH[0]) / (TH[1] / TH[0]) - TOT['rih']) < 0.005 and abs((UV[1] / UV[0]) / (SB[1] / SB[0]) - TOT['riv']) < 0.005)
NC, NP = len(CHK), sum(c[2] for c in CHK)
print(f"{NP} of {NC} checks passed"); [print("FAIL", c) for c in CHK if not c[2]]

# ---------------- 4. Template and slide kit ----------------
p = Presentation(TEMPLATE)
OLD = list(p.slides)
ORIG2 = {int(h.name.split("_")[1]): h._element for h in OLD[-1].shapes if h.name.startswith("PROTO_")}
S4 = {h.shape_id: h for h in p.slides[3].shapes}
BAR_T = next(h for h in p.slides[2].shapes if h.has_chart)
COL_T = S4[16]
X0, CW = 411480, 8732520
RW = 9144000 - X0; half = int((RW - 137160) / 2); x2 = X0 + half + 137160; W_L = 11365992
GREEN, RED, GREY, DARK, GOLD, MID = "1A7F37", "B42318", "8C8C8C", "1F1F1F", "FFBD00", "595959"
up = lambda t: (t, GREEN, True); dn = lambda t: (t, RED, True); nt = lambda t: (t, MID, True)
arrow = lambda v, txt: up(f"▲ {txt}") if v > 0 else dn(f"▼ {txt}") if v < 0 else nt(txt)

class Slide:
    def __init__(self, sec, mid, title, sub, data, footer, keep_takeaways=True):
        s = p.slides.add_slide(p.slides[3].slide_layout); self.s = s
        for ph in list(s.shapes): ph._element.getparent().remove(ph._element)
        self.tree = s.shapes._spTree
        for sid in [2] + list(range(3, 13)) + ([22, 23, 24, 25, 26] if keep_takeaways else []):
            self.tree.append(copy.deepcopy(S4[sid]._element))
        self.N = {x.shape_id: x for x in s.shapes}
        for sid, t in ((2, title), (7, sec), (8, mid), (10, data), (11, sub), (12, footer)): self.set(sid, t)
        self.nid = 200
    def set(self, sid, text, pi=0, ri=0):
        para = self.N[sid].text_frame.paragraphs[pi]; rs = para.runs; rs[ri].text = text
        for r in rs[ri + 1:]: r._r.getparent().remove(r._r)
    def takeaways(self, items, nxt):
        tf = self.N[24].text_frame; ps = tf.paragraphs
        while len(tf.paragraphs) < len(items): tf.paragraphs[-1]._p.addnext(copy.deepcopy(ps[0]._p))
        for pp in tf.paragraphs[len(items):]: pp._p.getparent().remove(pp._p)
        for i, t in enumerate(items):
            rs = tf.paragraphs[i].runs; rs[0].text = f"{i+1}  "; rs[1].text = t
            for r in rs[2:]: r._r.getparent().remove(r._r)
        self.set(26, nxt, 0, 1)
    def place(self, el, x, y, cx, cy, runs=None):
        e = copy.deepcopy(el); self.nid += 1
        nv = e.find(".//" + qn("p:cNvPr")); nv.set("id", str(self.nid)); nv.set("name", f"Shape {self.nid}")
        e.find(".//" + qn("a:off")).set("x", str(int(x))); e.find(".//" + qn("a:off")).set("y", str(int(y)))
        e.find(".//" + qn("a:ext")).set("cx", str(int(cx))); e.find(".//" + qn("a:ext")).set("cy", str(int(cy)))
        if runs:
            para = e.find(".//" + qn("a:p")); rs = para.findall(qn("a:r")); proto = rs[0]
            for r in rs: para.remove(r)
            for text, color, bold in runs:
                r = copy.deepcopy(proto); rpr = r.find(qn("a:rPr")); rpr.set("b", "1" if bold else "0"); rpr.attrib.pop("dirty", None)
                rpr.find(".//" + qn("a:srgbClr")).set("val", color); r.find(qn("a:t")).text = text; para.append(r)
        self.tree.append(e); return e
    def cards(self, cards, y=1325880, width=CW):
        P = width / len(cards)
        for i, (lab, val, l1, l2) in enumerate(cards):
            x = X0 + i * P; w = P - 128016
            if i: self.place(ORIG2[16], x - 64008, y + 36576, 0, 676656)
            self.place(ORIG2[13], x, y, w, 146304, [(lab, GREY, False)])
            self.place(ORIG2[14], x, y + 155448, w, 274320, [(val, DARK, True)])
            if l1: self.place(ORIG2[15], x, y + 429768, w, 128016, [l1])
            if l2: self.place(ORIG2[15], x, y + 566928, w, 128016, [(l2, GREY, False)])
        self.place(ORIG2[40], X0, y + 768096, width, 0)
    def heading(self, x, y, w, text, unit):
        self.place(S4[13]._element, x, y, w - 548640, 155448, [(text, DARK, True)])
        self.place(S4[14]._element, x + w - 548640, y + 9144, 548640, 155448, [(unit, GREY, False)])
        self.place(S4[15]._element, x, y + 201168, w, 0)
    def chart(self, tmpl, x, y, w, hgt, cats, series, fmt, labels=True):
        cd = CategoryChartData(); cd.categories = cats
        for k, v in series.items(): cd.add_series(k, v)
        kind = XL_CHART_TYPE.BAR_CLUSTERED if tmpl is BAR_T else XL_CHART_TYPE.COLUMN_CLUSTERED
        gf = self.s.shapes.add_chart(kind, x, y, w, hgt, cd)
        part = gf.chart_part; rid = next(r.rId for r in part.rels.values() if r.reltype.endswith("/package"))
        el = copy.deepcopy(tmpl.chart.part._element); el.find(qn("c:externalData")).set(qn("r:id"), rid); part._element = el
        ch = gf.chart; ch.replace_data(cd); ch.has_title = False
        for ser in ch.plots[0].series:
            if labels:
                dl = ser.data_labels; dl.number_format = fmt; dl.number_format_is_linked = False
            else:
                d = ser._element.find(qn("c:dLbls"))
                if d is not None: ser._element.remove(d)
        if not labels:
            d = ch.plots[0]._element.find(qn("c:dLbls"))
            if d is not None: d.find(qn("c:showVal")).set("val", "0")
        return ch
    def table(self, x, y, widths, rows, rh=219456, bold_first_rows=0):
        e = copy.deepcopy(S4[21]._element); self.nid += 1
        e.find(".//" + qn("p:cNvPr")).set("id", str(self.nid))
        tbl = e.find(".//" + qn("a:tbl")); grid = tbl.find(qn("a:tblGrid")); trs = tbl.findall(qn("a:tr"))
        H0, H = trs[0].findall(qn("a:tc"))[0], trs[0].findall(qn("a:tc"))[1]
        B0 = [trs[1].findall(qn("a:tc"))[0], trs[2].findall(qn("a:tc"))[0]]; B = [trs[1].findall(qn("a:tc"))[1], trs[2].findall(qn("a:tc"))[1]]
        proto_tr = trs[0]
        for c in grid.findall(qn("a:gridCol")): grid.remove(c)
        for tr in trs: tbl.remove(tr)
        for wdt in widths: grid.append(grid.makeelement(qn("a:gridCol"), {"w": str(int(wdt))}))
        for ri, row in enumerate(rows):
            tr = copy.deepcopy(proto_tr); tr.set("h", str(rh if ri else 228600))
            for tc in tr.findall(qn("a:tc")): tr.remove(tc)
            for ci, v in enumerate(row):
                src = (H0 if ci == 0 else H) if ri == 0 else (B0 if ci == 0 else B)[(ri - 1) % 2]
                tc = copy.deepcopy(src); r = tc.find(".//" + qn("a:r")); r.find(qn("a:t")).text = v
                if 0 < ri <= bold_first_rows: r.find(qn("a:rPr")).set("b", "1")
                tr.append(tc)
            tbl.append(tr)
        xf = e.find(".//" + qn("p:xfrm"))
        xf.find(qn("a:off")).set("x", str(int(x))); xf.find(qn("a:off")).set("y", str(int(y)))
        xf.find(qn("a:ext")).set("cx", str(int(sum(widths)))); xf.find(qn("a:ext")).set("cy", str(int(rh * (len(rows) - 1) + 228600)))
        self.tree.append(e)
    def notes(self, t): self.s.notes_slide.notes_text_frame.text = t

def rows(s, R, y0, rp, head_w=6217920, ref_x=8138160, text_h=320040):
    for i, (num, tag, head, text, ref) in enumerate(R):
        y = y0 + i * rp
        s.place(ORIG2[41], X0, y, 1417320, 228600, [(num, GOLD, True)])
        s.place(ORIG2[15], X0, y + 237744, 1463040, 128016, [tag] if isinstance(tag, tuple) else [(tag, MID, True)])
        s.place(ORIG2[42], 1920240, y, head_w, 182880, [(head, DARK, True)])
        s.place(ORIG2[43], 1920240, y + 182880, head_w, text_h, [(text, MID, False)])
        if ref: s.place(ORIG2[44], ref_x, y, 1005840, 182880, [(ref, GREY, False)])
        s.place(ORIG2[45], X0, y + rp - 73152, W_L, 0)
def series_color(ch, i, hexc):
    f = ch.plots[0].series[i].format.fill; f.solid(); f.fore_color.rgb = RGBColor.from_string(hexc)
def axis(ch, fmt):
    ta = ch.value_axis.tick_labels; ta.number_format = fmt; ta.number_format_is_linked = False

# ---------------- 5. Text helpers ----------------
K_ = lambda v: f"{v/1e3:.1f}K"; Mh = lambda v: f"{v/1e6:.2f}M"; pcs = lambda v: f"{v:+.1f}%"
pcb = lambda v: f"{v:+.0f}%" if abs(v) >= 100 else pcs(v)                       # large growth rates without decimals
lst = lambda xs: ", ".join(xs[:-1]) + (" and " if len(xs) > 1 else "") + xs[-1] if xs else "none"
def frac_word(r):
    words = [(0.25, "a quarter"), (1 / 3, "a third"), (0.5, "half"), (2 / 3, "two thirds"), (0.75, "three quarters")]
    return min(words, key=lambda w: abs(w[0] - r))[1]
keep_h = [m["name"] for m in MKT if m["rih"] >= 0.95]
by_riv = sorted(MKT, key=lambda m: -m["riv"])                                  # country lists run from best to worst reach
on_par = [m["name"] for m in by_riv if seg(m).startswith("On par")]
lagboth = [m["name"] for m in by_riv if seg(m) == "Reach and hours both lag"]
lagreach = [m["name"] for m in by_riv if seg(m) == "Hours keep pace, reach lags"]
over_reach = [m["name"] for m in MKT if m["riv"] > 1.0]
srt = sorted(MKT, key=lambda m: -m["riv"])                     # reach RI, high to low
low4 = [m["name"] for m in srt[::-1][:4]]
by_size = sorted(MKT, key=lambda m: -m["subs26"])
largest = by_size[0]
hours_keep = TOT["rih"] >= 0.95; reach_keep = TOT["riv"] >= 0.95
hours_ph = "UCL hours track the platform" if hours_keep else "UCL hours grow slower than the platform"
reach_ph = "UCL viewers grew slower than TOD subscribers" if TOT["riv"] < 1 else "UCL viewers grew at least as fast as TOD subscribers"
UPDATED = f"YTD 1 JAN TO {END_TXT.upper()}"
FOOT = ("MEASURED  ·  Source: TOD viewer sessions (1+ min, teasers/trailers excluded; UCL = UEFA Champions League football) "
        "and DIM subscriber table (new/winback subscriptions overlapping the window; non-commercial and daily/weekly excluded). "
        f"D2C only (B2B / Indirect excluded). Excluding World Cup hours. YTD = {YTD_TXT} each year.")
DATA_TXT = f"Data: D2C · YTD 2025 (to {E25}) vs YTD 2026 (to {E26})"
NEW = []

# ================= 2. Executive summary =================
eng_better = TOT["vy"] > THPV_G
if TOT["drv"] == "Subscriber base growth" and not reach_keep:
    t2 = "UCL is growing mainly because TOD is growing, not because more of our subscribers are choosing UCL."
elif hours_keep and reach_keep:
    t2 = "UCL is growing at least as fast as TOD, in both viewers and viewing time."
else:
    t2 = (f"UCL viewing time grew {'as fast as' if hours_keep else 'slower than'} TOD, and UCL viewers grew "
          f"{'slower than' if not reach_keep else 'as fast as'} TOD subscribers.")
s = Slide("SUMMARY", "UCL VS TOD PLATFORM · EXECUTIVE SUMMARY", t2,
          f"IS UCL GROWTH GENUINE AUDIENCE INTEREST OR TOD PLATFORM GROWTH? · D2C · EXCLUDING WORLD CUP HOURS · {UPDATED}", DATA_TXT, FOOT, keep_takeaways=False)
sh_d = SH[1] - SH[0]; pen_d = TOT["p26"] - TOT["p25"]
s.cards([("UCL UNIQUE VIEWERS", K_(UV[1]), arrow(TOT["uv"], f"{pcs(TOT['uv'])} YoY (YTD)"), f"2025 YTD: {K_(UV[0])}"),
         ("UCL HOURS", Mh(UH[1]), arrow(TOT["uh"], f"{pcs(TOT['uh'])} YoY (YTD)"), f"2025 YTD: {Mh(UH[0])}"),
         ("TOD D2C ACTIVE SUBS", K_(SB[1]), arrow(TOT["sub"], f"{pcs(TOT['sub'])} YoY (YTD)"), f"2025 YTD: {K_(SB[0])}"),
         ("TOD HOURS", Mh(TH[1]), arrow(TOT["th"], f"{pcs(TOT['th'])} YoY (YTD)"), f"2025 YTD: {Mh(TH[0])}"),
         ("UCL SHARE OF TOD HOURS", f"{SH[1]:.1f}%", nt("flat YoY") if abs(sh_d) < 0.5 else arrow(sh_d, f"{sh_d:+.1f} pts YoY"), f"2025 YTD: {SH[0]:.1f}%"),
         ("UCL PENETRATION", f"{TOT['p26']:.1f}%", arrow(pen_d, f"{pen_d:+.1f} pts YoY"), f"2025 YTD: {TOT['p25']:.1f}%")], width=W_L)
r3_text = (f"Hours per UCL viewer {TOT['v25']:.1f} to {TOT['v26']:.1f} ({pcs(TOT['vy'])}), "
           + (f"{frac_word(TOT['vy'] / THPV_G)} of the platform drop in hours per viewer ({THPV_G:.1f}%)." if TOT['vy'] < 0 and THPV_G < 0 and TOT['vy'] > THPV_G
              else f"vs platform hours per viewer {pcs(THPV_G)}."))
rows(s, [(f"{TOT['rih']:.2f}", "RI, UCL hours vs TOD hours", "Hours: UCL keeps pace with the platform" if hours_keep else "Hours: UCL grows slower than the platform",
          f"UCL hours {pcs(TOT['uh'])} vs TOD hours {pcs(TOT['th'])}, and UCL " + ("keeps its" if abs(sh_d) < 0.5 else "moves to a")
          + f" {SH[1]:.1f}% share of TOD viewing hours" + (" in both years." if abs(sh_d) < 0.5 else f" (from {SH[0]:.1f}%)."), "slides 3, 4"),
         (f"{TOT['riv']:.2f}", "RI, UCL viewers vs TOD subscribers", "Reach: " + reach_ph,
          f"UCL unique viewers {pcs(TOT['uv'])} ({K_(UV[0])} to {K_(UV[1])}) vs all TOD D2C active subscribers, across all content, {pcs(TOT['sub'])} "
          f"({K_(SB[0])} to {K_(SB[1])}). The share of TOD subscribers who watch UCL {'fell' if pen_d < 0 else 'rose'} from {TOT['p25']:.1f}% to {TOT['p26']:.1f}%.", "slides 3, 7"),
         (pcs(TOT["vy"]), "UCL hours per viewer", "Fans who watch UCL stay engaged" if eng_better else "UCL engagement fell faster than the platform", r3_text, "slide 4"),
         (pcs(TOT["sub"]), "TOD D2C subscribers YoY",
          "Why UCL hours grew: more TOD subscribers, not more UCL viewing per fan" if TOT["drv"] == "Subscriber base growth" else f"Why UCL hours moved: {TOT['drv'].lower()}",
          (f"UCL hours rose {TOT['uh']:.1f}% because TOD has {TOT['sub']:.1f}% more subscribers. Two things held it back: fewer of them watch UCL "
           f"({TOT['p26']:.1f}% vs {TOT['p25']:.1f}%) and each UCL viewer watched a little less ({TOT['v26']:.1f} vs {TOT['v25']:.1f} hours)."
           if TOT["drv"] == "Subscriber base growth" and TOT["py"] < 0 and TOT["vy"] < 0 else
           f"UCL hours {'rose' if TOT['uh'] >= 0 else 'fell'} {abs(TOT['uh']):.1f}% while TOD has {abs(TOT['sub']):.1f}% {'more' if TOT['sub'] >= 0 else 'fewer'} subscribers. "
           f"Share of subscribers watching UCL: {TOT['p26']:.1f}% vs {TOT['p25']:.1f}%; hours per UCL viewer: {TOT['v26']:.1f} vs {TOT['v25']:.1f}."), "slide 8"),
         (f"{len(over_reach)} / 14", "markets adding UCL viewers faster than TOD subs",
          "By market: " + ("reach lags everywhere" if not over_reach else f"reach lags in {14 - len(over_reach)} of 14")
          + (", hours keep pace in most" if len(keep_h) > 7 else f", hours keep pace in {len(keep_h)}"),
          f"UCL hours keep pace in {len(keep_h)} of 14 markets; " + (f"{', '.join(on_par)} are on par on both. " if on_par else "none is on par on both. ")
          + f"Largest gaps: {lst(low4)}.", "slides 5-8")], 2194560, 798576)
s.notes("Answer to the manager question. Built by cell B from the ppt_data_growth CSVs (cell A).")
NEW.append(s)

# ================= 3. Overall growth =================
s = Slide("OVERALL", "UCL VS TOD PLATFORM GROWTH",
          f"UCL viewing time grew {'as fast as' if hours_keep else 'slower than'} TOD, {'but' if hours_keep != reach_keep else 'and'} UCL viewers grew "
          f"{'slower than' if not reach_keep else 'as fast as'} TOD subscribers.",
          "YOY GROWTH, YTD · UCL VS TOD D2C PLATFORM, EXCLUDING WORLD CUP HOURS · RI = (1 + UCL GROWTH) / (1 + TOD GROWTH); 1.00 = TRACKING, BELOW 0.95 = UNDER-INDEXING", DATA_TXT, FOOT)
G = sorted([("TOD D2C active subscribers", TOT["sub"]), ("TOD viewers", TV_G), ("UCL unique viewers", TOT["uv"]), ("TOD hours", TOT["th"]), ("UCL hours", TOT["uh"])], key=lambda kv: -kv[1])
RI = sorted([("UCL hours vs TOD hours", TOT["rih"]), ("UCL viewers vs TOD viewers", RI_TV), ("UCL viewers vs TOD subscribers", TOT["riv"])], key=lambda kv: -kv[1])
s.heading(X0, 1371600, half, "YoY growth, UCL vs platform", "%")
s.chart(BAR_T, X0, 1618488, half, 2148840, [k for k, v in G][::-1], {"YoY %": [v for k, v in G][::-1]}, '0.0"%"')
s.heading(x2, 1371600, half, "Relative Index by comparison", "1.00 = tracking")
s.chart(BAR_T, x2, 1618488, half, 2148840, [k for k, v in RI][::-1], {"RI": [v for k, v in RI][::-1]}, "0.00")
s.table(X0, 3931920, [3200400, 1828800, 1828800, 1874520], [
    ["KPI", "2025 YTD", "2026 YTD", "YoY"],
    ["UCL unique viewers", K_(UV[0]), K_(UV[1]), pcs(TOT["uv"])],
    ["UCL hours", Mh(UH[0]), Mh(UH[1]), pcs(TOT["uh"])],
    ["TOD D2C active subscribers (all content)", K_(SB[0]), K_(SB[1]), pcs(TOT["sub"])],
    ["TOD active viewers", K_(TV[0]), K_(TV[1]), pcs(TV_G)],
    ["TOD hours", Mh(TH[0]), Mh(TH[1]), pcs(TOT["th"])],
    ["Growth Index (UCL % / TOD %): hours / viewers vs subs", "", "", f"{TOT['gih']:.2f} / {TOT['giv']:.2f}"]], rh=228600)
s.takeaways([f"UCL hours {pcs(TOT['uh'])} vs TOD hours {pcs(TOT['th'])} (RI {TOT['rih']:.2f}): "
             + ("UCL consumption grows with the platform." if hours_keep else "UCL consumption grows slower than the platform."),
             f"UCL viewers {pcs(TOT['uv'])} vs TOD D2C subscribers {pcs(TOT['sub'])} (RI {TOT['riv']:.2f}): "
             + ("UCL viewers grew slower than the subscriber base." if TOT['riv'] < 1 else "UCL viewers kept pace with the subscriber base."),
             f"Growth Index (as requested): {TOT['gih']:.2f} on hours, {TOT['giv']:.2f} on viewers; RI is used for the class.",
             f"In absolute terms UCL {('still added' if not reach_keep else 'added') if UV[1] >= UV[0] else 'lost'} {K_(abs(UV[1] - UV[0]))} viewers and {Mh(abs(UH[1] - UH[0]))} hours."],
            "Use the Relative Index as the reference when reporting UCL vs platform growth.")
s.notes("Source: ppt_data_growth/g_totals.csv (cell A).")
NEW.append(s)

# ================= 4. Share and engagement =================
s = Slide("ENGAGEMENT", "SHARE OF VIEWING AND ENGAGEMENT",
          (f"UCL is still about 1 in every {builtins.round(100 / SH[1])} hours watched on TOD, the same as last year." if abs(sh_d) < 0.5
           else f"UCL is now about 1 in every {builtins.round(100 / SH[1])} hours watched on TOD ({SH[1]:.0f}%, {'up' if sh_d > 0 else 'down'} from {SH[0]:.0f}% last year)."),
          "UCL SHARE OF TOD HOURS BY MONTH AND ENGAGEMENT PER VIEWER AND PER SUBSCRIBER · 2025 VS 2026 YTD · EXCLUDING WORLD CUP HOURS", DATA_TXT, FOOT)
sh25 = [round(u / t * 100, 1) if t else 0 for u, t in zip(U25, T25)]; sh26 = [round(u / t * 100, 1) if t else 0 for u, t in zip(U26, T26)]
s.heading(X0, 1371600, RW, "UCL share of TOD hours", "%")
ch = s.chart(COL_T, X0, 1618488, RW, 2148840, MON, {"2025": sh25, "2026": sh26}, "0", labels=False); axis(ch, '0"%"')
s.table(X0, 3931920, [3474720, 1600200, 1600200, 2057400], [
    ["Metric", "2025 YTD", "2026 YTD", "Change"],
    ["UCL share of TOD hours", f"{SH[0]:.2f}%", f"{SH[1]:.2f}%", f"{SH[1] - SH[0]:+.2f} pts"],
    ["UCL reach of TOD viewers", f"{RCH[0]:.1f}%", f"{RCH[1]:.1f}%", f"{RCH[1] - RCH[0]:+.1f} pts"],
    ["UCL penetration (share of TOD subs watching UCL)", f"{TOT['p25']:.1f}%", f"{TOT['p26']:.1f}%", f"{pen_d:+.1f} pts"],
    ["UCL hours per UCL viewer", f"{TOT['v25']:.2f}", f"{TOT['v26']:.2f}", pcs(TOT["vy"])],
    ["TOD hours per viewer", f"{THPV[0]:.2f}", f"{THPV[1]:.2f}", pcs(THPV_G)],
    ["UCL hours per subscriber", f"{TOT['s25']:.2f}", f"{TOT['s26']:.2f}", pcs(TOT["sy"])]], rh=228600)
season = [i for i in range(len(MON)) if U25[i] >= 0.03 * sum(U25)]                 # in-season months only
best = max(season, key=lambda i: U26[i] / U25[i]) if season else 0
s.takeaways([(f"UCL's share of TOD viewing hours is flat at {SH[1]:.1f}%: UCL consumption grows exactly with the platform." if abs(sh_d) < 0.5
              else f"UCL's share of TOD viewing hours moved {sh_d:+.1f} pts to {SH[1]:.1f}%."),
             f"{MON[best]} 2026 was the strongest UCL month vs 2025 ({(U26[best] / U25[best] - 1) * 100:+.0f}% hours; share {sh25[best]:.1f}% to {sh26[best]:.1f}%).",
             f"Hours per UCL viewer {'fell' if TOT['vy'] < 0 else 'rose'} {abs(TOT['vy']):.1f}%"
             + (f", about {frac_word(TOT['vy'] / THPV_G)} of the platform drop ({THPV_G:.1f}%)." if TOT['vy'] < 0 and THPV_G < 0 and TOT['vy'] > THPV_G else f" vs platform {pcs(THPV_G)}."),
             f"Hours per subscriber {'fell' if TOT['sy'] < 0 else 'rose'} {abs(TOT['sy']):.1f}%" + (" because many new subscribers do not watch UCL." if TOT['py'] < 0 else ".")],
            "Track UCL reach of TOD viewers as the cleanest UCL interest signal.")
s.notes("Source: ppt_data_growth/g_monthly.csv and g_totals.csv. Monthly share = UCL hours / TOD hours.")
NEW.append(s)

# ================= 5. Market momentum =================
s = Slide("MARKETS", "UCL MOMENTUM BY MARKET",
          f"UCL viewing time kept up with TOD in {len(keep_h)} of 14 countries, but UCL viewers grew slower than subscribers in "
          + ("all 14." if not over_reach else f"{14 - len(over_reach)} of 14."),
          "RELATIVE INDEX BY MARKET, EXCLUDING WORLD CUP HOURS · REACH = UCL VIEWERS VS TOD D2C ACTIVE SUBSCRIBERS · HOURS = UCL HOURS VS TOD HOURS · 1.00 = TRACKING", DATA_TXT, FOOT)
s.heading(X0, 1371600, RW, "Relative Index: reach and hours, by market (sorted by reach)", "1.00 = tracking")
ch = s.chart(COL_T, X0, 1618488, RW, 2011680, ["Total"] + [m["name"] for m in srt],
             {"Reach RI (UCL viewers vs TOD subs)": [TOT["riv"]] + [m["riv"] for m in srt], "Hours RI (UCL vs TOD hours)": [TOT["rih"]] + [m["rih"] for m in srt]}, "0.00")
axis(ch, "0.0")
s.table(X0, 3794760, [2286000, 3200400, 3246120], [
    ["Segment", "Markets", "What it means"],
    ["On par: reach and hours keep pace", ", ".join(on_par) or "None", "UCL grows with the platform on both measures"],
    ["Hours keep pace, reach lags", ", ".join(lagreach) or "None", "Fans watch as much, but fewer new subscribers adopt UCL"],
    ["Reach and hours both lag", ", ".join(lagboth) or "None", "UCL is losing ground to other TOD content"]], rh=457200)
s.takeaways([f"Closest to parity on reach: {', '.join(f'{m['name']} ({m['riv']:.2f})' for m in srt[:3])}.",
             f"Largest reach gaps: {', '.join(f'{m['name']} ({m['riv']:.2f})' for m in srt[::-1][:3])}.",
             f"{largest['name']}, the largest market, " + ("lags on both" if seg(largest) == "Reach and hours both lag" else "is at")
             + f" reach ({largest['riv']:.2f}) and hours ({largest['rih']:.2f}).",
             (f"{lst(sorted(CAUTION))}: read with caution (penetration above 100%, two country sources)." if CAUTION else "All markets have penetration below 100%.")],
            "Prioritise UCL activation where subscriber growth is largest and reach RI is lowest: "
            + lst([m["name"] for m in by_size if m["riv"] < 0.95 and m["name"] not in CAUTION][:3]) + ".")
s.notes("Segments: hours RI >= 0.95 = keeps pace; reach RI >= 0.95 = keeps pace. Source: ppt_data_growth/g_markets.csv.")
NEW.append(s)

# ================= 6. Growth Index table =================
s = Slide("MARKETS", "GROWTH INDEX BY MARKET",
          f"In {'all 14 countries' if not over_reach else f'{14 - len(over_reach)} of 14 countries'}, UCL gained viewers more slowly than TOD gained subscribers.",
          "GI = UCL GROWTH % / TOD GROWTH % (AS REQUESTED) · RI = (1 + UCL GROWTH) / (1 + TOD GROWTH) · EXCLUDING WORLD CUP HOURS · SORTED BY REACH RI", DATA_TXT, FOOT)
rws = [["Market", "UCL viewers YoY", "TOD subs YoY", "GI viewers", "RI viewers", "UCL hrs YoY", "TOD hrs YoY", "GI hours", "RI hours", "Segment"]]
for m in [TOT] + srt:
    rws.append([m["name"] + (" *" if m["name"] in CAUTION else ""), pcs(m["uv"]), pcs(m["sub"]), f"{m['giv']:.2f}", f"{m['riv']:.2f}", pcs(m["uh"]), pcs(m["th"]),
                f"{m['gih']:.2f}", f"{m['rih']:.2f}", "Total" if m is TOT else seg(m).split(":")[0]])
s.table(X0, 1371600, [1325880, 868680, 777240, 685800, 685800, 822960, 822960, 685800, 685800, 1371600], rws, rh=219456, bold_first_rows=1)
neg = [m for m in MKT if m["uv"] < 0 and m["sub"] < 0]
fast = max(MKT, key=lambda m: m["sub"]); wide = srt[-1]
s.takeaways([(f"GI and RI agree except where growth is negative: {neg[0]['name']} shows GI {neg[0]['giv']:.2f} on viewers although UCL viewers fell {abs(neg[0]['uv']):.1f}%."
              if neg else "GI and RI rank the markets the same way; RI is used because it stays meaningful when growth is near zero."),
             f"{fast['name']}: subscribers {pcb(fast['sub'])} vs UCL viewers {pcb(fast['uv'])}.",
             f"{wide['name']}: subscribers {pcs(wide['sub'])} vs UCL viewers {pcs(wide['uv'])}, the widest reach gap.",
             "* Penetration above 100%: viewer and subscriber countries come from different sources." if CAUTION else "All markets use one country per viewer and subscriber."],
            "Classify markets with RI; show GI only as the requested reference.")
s.notes("Segment rule: hours RI >= 0.95 keeps pace; reach RI >= 0.95 keeps pace.")
NEW.append(s)

# ================= 7. Penetration and engagement by market =================
dd = lambda m: m["name"] + ("*" if m["name"] in CAUTION else "")
pen_fell = sum(m["py"] < 0 for m in MKT); hpv_rose = [m["name"] for m in sorted(MKT, key=lambda m: -m["vy"]) if m["vy"] > 0]
s = Slide("ENGAGEMENT", "PENETRATION & ENGAGEMENT BY MARKET",
          f"In {'all 14 countries' if pen_fell == 14 else f'{pen_fell} of 14 countries'}, a smaller share of TOD subscribers now watch UCL; "
          f"viewing per UCL fan rose in {len(hpv_rose)}.",
          "UCL VIEWER PENETRATION (UCL VIEWERS / D2C ACTIVE SUBSCRIBERS) AND UCL HOURS PER VIEWER · 2025 VS 2026 YTD · EXCLUDING WORLD CUP HOURS", DATA_TXT, FOOT)
ps = sorted(MKT, key=lambda m: -m["p26"]); hs = sorted(MKT, key=lambda m: -m["v26"])
s.heading(X0, 1371600, RW, "UCL penetration of D2C active subscribers (%)", "2025 vs 2026")
ch = s.chart(COL_T, X0, 1618488, RW, 2057400, ["Total"] + [dd(m) for m in ps], {"2025": [TOT["p25"]] + [m["p25"] for m in ps], "2026": [TOT["p26"]] + [m["p26"] for m in ps]}, "0"); axis(ch, "0")
s.heading(X0, 3840480, RW, "UCL hours per UCL viewer", "2025 vs 2026")
ch = s.chart(COL_T, X0, 4087368, RW, 2057400, ["Total"] + [dd(m) for m in hs], {"2025": [TOT["v25"]] + [m["v25"] for m in hs], "2026": [TOT["v26"]] + [m["v26"] for m in hs]}, "0.0"); axis(ch, "0")
fall = sorted(MKT, key=lambda m: m["p26"] - m["p25"])[:3]
s.takeaways([f"Overall penetration {TOT['p25']:.1f}% to {TOT['p26']:.1f}%; hours per subscriber {TOT['s25']:.2f} to {TOT['s26']:.2f}.",
             f"Largest penetration falls: {', '.join(f'{m['name']} ({m['p25']:.0f}% to {m['p26']:.0f}%)' for m in fall)}.",
             f"Hours per viewer rose in {lst(hpv_rose)}." if hpv_rose else "Hours per viewer fell in every market.",
             "* " + lst(sorted(CAUTION)) + " exceed 100% because viewer country (sessions) and subscriber country (DIM) differ." if CAUTION else "No market exceeds 100% penetration."],
            "Convert new subscribers into UCL viewers: penetration, not per-viewer engagement, is the gap.")
s.notes("Source: ppt_data_growth/g_markets.csv.")
NEW.append(s)

# ================= 8. Drivers by market =================
n_base = sum(m["drv"] == "Subscriber base growth" for m in MKT); strong = [m["name"] for m in MKT if m["drv"] == "Stronger UCL engagement"]
weak = [m["name"] for m in sorted(MKT, key=lambda m: -m["uh"]) if m["drv"] == "Weaker UCL engagement"]
s = Slide("DRIVERS", "WHAT DRIVES UCL GROWTH",
          f"In {n_base} of 14 countries, UCL grew because TOD has more subscribers"
          + (f"; only in {lst(strong)} did UCL fans watch more." if strong else "."),
          "UCL HOURS = TOD D2C SUBSCRIBERS X SHARE WHO WATCH UCL (PENETRATION) X HOURS PER UCL VIEWER · EXCLUDING WORLD CUP HOURS", DATA_TXT, FOOT)
rws = [["Market", "UCL hrs YoY", "TOD subs YoY", "Penetration YoY", "Hrs / viewer YoY", "Hrs / sub 2025", "Hrs / sub 2026", "Hrs / sub YoY", "Primary driver"]]
for m in [TOT] + sorted(MKT, key=lambda m: -m["uh"]):
    rws.append([m["name"] + (" *" if m["name"] in CAUTION else ""), pcs(m["uh"]), pcs(m["sub"]), pcs(m["py"]), pcs(m["vy"]), f"{m['s25']:.2f}", f"{m['s26']:.2f}", pcs(m["sy"]), m["drv"]])
s.table(X0, 1371600, [1325880, 777240, 777240, 914400, 914400, 777240, 777240, 822960, 1645920], rws, rh=219456, bold_first_rows=1)
hps_up = sorted([m for m in MKT if m["sy"] > 0], key=lambda m: -m["sy"])
s.takeaways([f"Overall: UCL hours {'rose' if TOT['uh'] >= 0 else 'fell'} {abs(TOT['uh']):.1f}% because TOD D2C subscribers grew {TOT['sub']:.1f}%; "
             f"fewer of them watching UCL ({TOT['p26']:.1f}% vs {TOT['p25']:.1f}%) and slightly less viewing per UCL viewer ({pcs(TOT['vy'])}) held it back."
             if TOT["drv"] == "Subscriber base growth" and TOT["py"] < 0 and TOT["vy"] < 0 else
             f"Overall: UCL hours {pcs(TOT['uh'])} = subscribers {pcs(TOT['sub'])}, penetration {pcs(TOT['py'])}, hours per viewer {pcs(TOT['vy'])}.",
             (f"Hours per subscriber rose only in {' and '.join(f'{m['name']} ({pcs(m['sy'])})' for m in hps_up)}." if hps_up else "Hours per subscriber fell in every market."),
             (f"{lst(weak)}: UCL hours fell as engagement weakened." if weak else "UCL hours grew in every market."),
             "Rule: UCL hours fell = weaker engagement; otherwise the largest positive growth factor."],
            "Report UCL hours per subscriber: it removes subscriber-base growth and shows genuine interest.")
s.notes("Growth factors multiply: (1 + subs) x (1 + penetration) x (1 + hours per viewer) = 1 + UCL hours growth.")
NEW.append(s)

# ================= 9. Recommendations =================
act = [m for m in by_size if m["riv"] < 0.95 and m["name"] not in CAUTION][:3]
gap3 = srt[::-1][:3]
shrink_h = sorted([m for m in MKT if m["uh"] < 0], key=lambda m: -m["uh"]); shrink_v = sorted([m for m in MKT if m["uv"] < 0], key=lambda m: -m["uv"])
hpv_up = sorted([m for m in MKT if m["vy"] > 0], key=lambda m: -m["vy"])
R = [("01", f"penetration {TOT['p25']:.1f}% to {TOT['p26']:.1f}%", "Activate new subscribers on UCL",
      "Put UCL in onboarding journeys, home-screen rails and match-day push for 2026 joiners, starting with "
      + lst([f"{m['name']} (" + ("subs " if i == 0 else "") + f"{pcs(m['sub'])}, " + ("reach RI " if i == 0 else "") + f"{m['riv']:.2f})" for i, m in enumerate(act)]) + ".", "slides 5-7"),
     ("02", f"subs {gap3[0]['sub']:+.0f}% vs UCL viewers {gap3[0]['uv']:+.0f}%", "Fix conversion in the fastest-growing markets",
      f"{lst([m['name'] for m in gap3])} need targeted UCL campaigns for recent joiners"
      + ("; reconcile subscriber and viewer country first (penetration above 100%)." if CAUTION & {m['name'] for m in gap3} else "."), "slides 6, 7")]
if shrink_h or shrink_v:
    R.append(("03", "UCL hours " + " / ".join(pcs(m["uh"]) for m in shrink_h) if shrink_h else "UCL viewers " + " / ".join(pcs(m["uv"]) for m in shrink_v),
              "Protect the markets where UCL is shrinking",
              (f"UCL hours fell in {lst([m['name'] for m in shrink_h])}" if shrink_h else "")
              + (", and " if shrink_h and shrink_v else "") + (f"UCL viewers fell in {lst([m['name'] + f' ({pcs(m['uv'])})' for m in shrink_v])}" if shrink_v else "")
              + ". Review kick-off scheduling, Arabic commentary and pricing there.", "slide 8"))
if hpv_up:
    R.append((f"0{len(R) + 1}", f"hours per viewer {hpv_up[0]['vy']:+.0f}% {hpv_up[0]['name']}", "Scale what drives engagement",
              f"Hours per viewer grew in {lst([m['name'] for m in hpv_up])}. Reuse their content mix (club focus, studio shows, highlights) in other markets.", "slide 7"))
R.append((f"0{len(R) + 1}", "RI and hours per subscriber", "Measure like for like",
          "Report UCL against TOD platform hours excluding World Cup hours, and track Relative Index and UCL hours per subscriber monthly by market.", "slides 3, 8"))
s = Slide("ACTIONS", "BUSINESS RECOMMENDATIONS",
          "Next steps: get new subscribers watching UCL, protect the countries where UCL is falling, and copy what works.",
          "WHAT TO DO NEXT · BASED ON THE RELATIVE INDEX, PENETRATION AND DRIVER ANALYSIS", DATA_TXT, FOOT, keep_takeaways=False)
rows(s, R, 1371600, 960120, head_w=8412480, ref_x=10607040)
s.notes("Recommendations consolidate the next steps on slides 3-8.")
NEW.append(s)

# ================= 10. Method =================
s = Slide("METHOD", "DEFINITIONS & METHOD", "How we calculated each number, and how this deck differs from the main UCL deck.",
          "DEFINITIONS, SCOPE AND CAVEATS", DATA_TXT, FOOT, keep_takeaways=False)
s.table(X0, 1371600, [2286000, 9079992], [
    ["Item", "Definition"],
    ["Scope", f"D2C only (B2B / Indirect and B2B - Provisioned excluded), YTD {YTD_TXT} 2025 and 2026. The main UCL deck counts all viewers, "
              f"so its UCL totals are higher than the D2C figures here ({K_(UV[1])})."],
    ["UCL viewers / hours", "Distinct viewers and playing time of UEFA Champions League football sessions (1+ min, no dotted viewer IDs). Hours = minutes / 60, so hours and minutes grow at the same rate."],
    ["TOD active viewers / hours", "Distinct viewers and playing time of all D2C sessions (1+ min), teasers and trailers excluded."],
    ["Excluding World Cup hours", "World Cup viewing is excluded from TOD hours, TOD viewers and active subscribers in both years."],
    ["TOD D2C active subscribers", "All TOD D2C subscribers across all content, not only UCL viewers: distinct customers with a D2C new / winback subscription overlapping the window; non-commercial and daily / weekly excluded."],
    ["Market", "Viewer: country with the most TOD minutes in the year (excluding World Cup hours). Subscriber: DIM country of the latest subscription."],
    ["Growth Index / Relative Index", "GI = UCL growth % / TOD growth % (as requested; misleading when growth is near zero or negative). RI = (1 + UCL growth) / (1 + TOD growth). "
                                      "RI >= 0.95 = keeps pace (0.95-1.05 tracking, above 1.05 over-indexing); below 0.95 = under-indexing."],
    ["Penetration and per-unit KPIs", "Penetration = share of TOD D2C active subscribers who watched UCL (UCL viewers / active subscribers). Hours per subscriber = UCL hours / active subscribers. Hours per viewer = UCL hours / UCL viewers."],
    ["Growth drivers", "(1 + subscriber growth) x (1 + penetration change) x (1 + hours-per-viewer change) = 1 + UCL hours growth. Primary driver: weaker engagement if UCL hours fell, "
                       "otherwise the largest positive factor."],
    ["Caveats", (f"Penetration mixes two country sources, so {lst(sorted(CAUTION))} exceed 100%. " if CAUTION else "") + f"Data runs to {END_TXT} in both years."]],
    rh=402336)
s.notes(f"Internal checks on these figures: {NP} of {NC} passed.")
NEW.append(s)

# ================= 11. Validation =================
GD = {"Relative Index (RI)": "RI = (1 + UCL growth) / (1 + TOD growth) recomputed for viewers and hours, for the total and all 14 markets (slides 2, 3, 5, 6).",
      "Growth Index (GI)": "GI = UCL growth % / TOD growth % recomputed for viewers and hours, for the total and all 14 markets (slides 3, 6).",
      "Penetration & engagement change": "YoY change in penetration, hours per viewer and hours per subscriber recomputed from the 2025 and 2026 values (slides 4, 7, 8).",
      "Per-subscriber identities": "Hours per subscriber = hours per viewer x penetration, checked for both years in the total and every market (slides 4, 8).",
      "Growth drivers": "(1 + subs) x (1 + penetration) x (1 + hours per viewer) = 1 + UCL hours growth, and each primary driver follows the stated rule (slide 8).",
      "Totals & overall consistency": "Monthly TOD and UCL hours add up to the YTD totals; overall penetration, UCL share of TOD hours and overall RI recomputed (slides 2-4)."}
cnt = {k: [0, 0] for k in GD}
for grp, d, ok, _ in CHK: cnt[grp][0] += 1; cnt[grp][1] += ok
s = Slide("VALIDATION", "VALIDATION SCORECARD",
          f"All {NC} checks passed: every number in this deck has been checked." if NP == NC
          else f"{NC - NP} of {NC} checks need review: see validation_checks_growth.csv.",
          f"HOW THE DECK WAS CHECKED · RESULT BY CHECK GROUP · RUN ON {date.today().day} {date.today().strftime('%b %Y').upper()}", DATA_TXT,
          f"VALIDATED  ·  {NC} checks recompute every Relative Index, Growth Index, penetration, per-viewer and per-subscriber figure and growth driver from the notebook values (cell A); "
          "full log in validation_checks_growth.csv.", keep_takeaways=False)
s.cards([("CHECKS RUN", f"{NC}", nt(f"{len(GD)} check groups"), ""),
         ("PASSED", f"{NP}", up(f"{NP / NC * 100:.0f}% of checks") if NP == NC else dn(f"{NP / NC * 100:.0f}% of checks"), ""),
         ("FAILED", f"{NC - NP}", nt("none" if NC == NP else "see log"), ""),
         ("MARKETS COVERED", "14 + total", nt("every market checked"), ""),
         ("CHECKS PER MARKET", "10", nt("same 10 checks each"), "")], width=W_L)
rows(s, [(f"{cnt[k][1]}/{cnt[k][0]}", ("PASS", GREEN, True) if cnt[k][0] == cnt[k][1] else ("CHECK", RED, True), k, GD[k], "") for k in GD], 2148840, 685800)
s.notes(f"{NP} of {NC} checks passed. Full log: validation_checks_growth.csv.")
NEW.append(s)
pd.DataFrame([{"Group": g_, "Check": d, "Result": "PASS" if ok else "FAIL", "Detail": det} for g_, d, ok, det in CHK]).to_csv(CHECKS_OUT, index=False)

# ---------------- 6. Cover, slide order, clean-up ----------------
c = {x.shape_id: x for x in OLD[0].shapes}
def ct(sid, t, pi=0):
    para = c[sid].text_frame.paragraphs[pi]; para.runs[0].text = t
    for r in para.runs[1:]: r._r.getparent().remove(r._r)
ct(3, "UEFA CHAMPIONS LEAGUE · GROWTH VS TOD PLATFORM")
ct(4, "Executive summary  ·  Overall growth  ·  Share & engagement  ·  Markets  ·  Drivers  ·  Recommendations  ·  Method  ·  Validation")
ct(5, f"Is UCL growth genuine audience interest or TOD platform growth? D2C, excluding World Cup hours ({YTD_TXT} each year)")
ct(6, f"YTD TO {D26.day} {D26.strftime('%B').upper()}"); ct(6, "2025 VS 2026  ·  D2C", 1)
OLD[0].notes_slide.notes_text_frame.text = "Built by cells A and B of the UCL notebook (ppt_data_growth CSVs)."
cp = p.core_properties; cp.title = "UCL Growth vs TOD Platform 2025 vs 2026"; cp.author = "TOD"; cp.last_modified_by = "TOD"
lstx = p.slides._sldIdLst
keep = [OLD[0].slide_id] + [x.s.slide_id for x in NEW]
by_id = {int(e.get("id")): e for e in lstx}
for e in list(lstx):
    if int(e.get("id")) not in keep: p.part.drop_rel(e.get(qn("r:id")))
    lstx.remove(e)
for i in keep: lstx.append(by_id[i])
buf = io.BytesIO(); p.save(buf)

# ---------------- 7. Make the XML strict enough for Windows PowerPoint ----------------
A_ = "http://schemas.openxmlformats.org/drawingml/2006/main"; P_ = "http://schemas.openxmlformats.org/presentationml/2006/main"
A16 = "http://schemas.microsoft.com/office/drawing/2014/main"
zi = zipfile.ZipFile(io.BytesIO(buf.getvalue())); o = io.BytesIO()
with zipfile.ZipFile(o, "w", zipfile.ZIP_DEFLATED) as zo:
    for it in zi.infolist():
        d = zi.read(it)
        if re.match(r"ppt/slides/slide\d+\.xml$", it.filename):
            root = etree.fromstring(d); seen = set(); els = list(root.iter("{%s}cNvPr" % P_)); mx = max(int(e.get("id")) for e in els)
            for e in els:                                                              # unique shape ids
                if e.get("id") in seen: mx += 1; e.set("id", str(mx))
                seen.add(e.get("id"))
            for e in root.iter():                                                      # integer coordinates
                for k in ("x", "y", "cx", "cy"):
                    v = e.get(k)
                    if v and re.fullmatch(r"-?\d+\.\d+", v): e.set(k, str(int(builtins.round(float(v)))))
            for tr in root.iter("{%s}tr" % A_):                                        # extLst last in table rows
                ext = tr.find("{%s}extLst" % A_)
                if ext is not None and tr[-1] is not ext: tr.remove(ext); tr.append(ext)
            for t in root.iter("{%s}tbl" % A_):                                        # unique row / column ids
                for k, e in enumerate(t.iter("{%s}rowId" % A16)): e.set("val", str(10000 + k))
                for k, e in enumerate(t.iter("{%s}colId" % A16)): e.set("val", str(20000 + k))
            d = etree.tostring(root, xml_declaration=True, encoding="UTF-8", standalone=True)
        zo.writestr(it, d)
with open(OUT, "wb") as f: f.write(o.getvalue())
print(f"Saved {OUT} ({len(keep)} slides) and {CHECKS_OUT}")
