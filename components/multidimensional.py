MULTIDIMENSIONAL_VERSION = "INO_MULTI_ASSET_DIMENSIONS_TIME_DISTRIBUTION_OLD_STYLE_FIT_2026_05_28"
print(f"[multidimensional] version: {MULTIDIMENSIONAL_VERSION}")

df = df.copy()

# ------------------------------------------------------------
# 0) Ensure Begin/End are merged into one transition
# ------------------------------------------------------------
if "Base_Event" not in df.columns:
    df["Base_Event"] = df["Event"].str.replace(r" (Begin|End)$", "", regex=True)

# ------------------------------------------------------------
# 1) Detect dimensions from "*Stamp" columns
# ------------------------------------------------------------
def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s).lower())

dim_stamp_cols = [c for c in df.columns if _norm(c).endswith("stamp")]

dim_map = {}
for stamp_col in dim_stamp_cols:
    dim_name = re.sub(r"[_\s]*stamp$", "", stamp_col, flags=re.IGNORECASE)
    dim_map[dim_name] = stamp_col
def _valid_type_value(x):
    s = str(x).strip()
    return s and s.upper() != "NA" and s.lower() != "nan" and s != "-"


def _candidate_families(s):
    s = str(s).strip()
    candidates = []

    # BatteryL / BatteryH -> Battery
    m = re.match(r"^(.+?)([A-Z])$", s)
    if m and len(m.group(1)) >= 3:
        candidates.append(m.group(1))

    # Battery1 / Battery01 -> Battery
    m = re.match(r"^(.+?)([0-9]+)$", s)
    if m and len(m.group(1)) >= 3:
        candidates.append(m.group(1))

    # Battery_L / Battery-H / Battery_01 -> Battery
    m = re.match(r"^(.+?)[_\-\s]+[A-Za-z0-9]+$", s)
    if m and len(m.group(1)) >= 3:
        candidates.append(m.group(1))

    return candidates


def _build_type_groups(type_values):
    clean_values = sorted({
        str(v).strip()
        for v in type_values
        if _valid_type_value(v)
    })

    candidate_to_sources = {}

    for v in clean_values:
        for cand in _candidate_families(v):
            candidate_to_sources.setdefault(cand, set()).add(v)

    groups = {}
    used = set()

    for v in clean_values:
        possible = [
            cand for cand, sources in candidate_to_sources.items()
            if v in sources and len(sources) > 1
        ]

        if possible:
            # choose longest valid family: Battery, not Batter
            family = max(possible, key=len)
            groups.setdefault(family, [])
            groups[family].append(v)
            used.add(v)

    for v in clean_values:
        if v not in used:
            groups[v] = [v]

    return groups

dynamic_type_groups = {}

if "Energy" in dim_map and "EnergyType" in df.columns:
    energy_stamp_col = dim_map.pop("Energy")

    dynamic_type_groups = _build_type_groups(df["EnergyType"].unique())

    for dim_name in dynamic_type_groups:
        dim_map[dim_name] = energy_stamp_col

multi_source_dimensions = {
    dim for dim, sources in dynamic_type_groups.items()
    if len(sources) > 1
}

# ------------------------------------------------------------
# 2) Compute timed transitions
#    (pair Begin/End + always first event of each trace)
# ------------------------------------------------------------
# build traces per case using Base_Event
df_sorted = df.sort_values(["ID", "Time_Stamp"])

def dedupe(seq):
    return [e for i, e in enumerate(seq) if i == 0 or e != seq[i-1]]

trace_per_case = (
    df_sorted.groupby("ID")["Base_Event"]
             .apply(list)
             .apply(dedupe)
             .tolist()
)

all_events = df["Event"]

begins = (
    all_events[all_events.str.endswith(" Begin")]
    .str.replace(" Begin", "", regex=False)
    .unique()
)
ends = (
    all_events[all_events.str.endswith(" End")]
    .str.replace(" End", "", regex=False)
    .unique()
)

timed_by_pair = set(begins).intersection(ends)

# Only configured first events are timed start/input transitions
configured_first_events = globals().get("FIRST_EVENTS", [])

if isinstance(configured_first_events, str):
    configured_first_events = [configured_first_events]

start_events = set(configured_first_events)

timed_transitions = timed_by_pair.union(start_events)

# ------------------------------------------------------------
# 3) Find matching "<Dimension>Type" column for each dimension
# ------------------------------------------------------------
all_cols = list(df.columns)

def find_type_col(dim_name: str):
    candidates = [
        f"{dim_name}Type",
        f"{dim_name}_Type",
        f"{dim_name} type",
    ]
    for c in candidates:
        if c in all_cols:
            return c

    target_norms = {_norm(f"{dim_name}type"), _norm(f"{dim_name}_type")}
    for c in all_cols:
        if _norm(c) in target_norms:
            return c

    return None

dim_type_map = {dim: find_type_col(dim) for dim in dim_map.keys()}

# ------------------------------------------------------------
# 4) Helper: check if a Type column has non-NaN meaningful values
# ------------------------------------------------------------
def has_type(series: pd.Series) -> bool:
    if series is None or series.empty:
        return False

    s = series.dropna()
    if s.empty:
        return False

    s_str = s.astype(str).str.strip()
    valid = (s_str != "") & (s_str.str.upper() != "NA") & (s_str.str.lower() != "nan")
    return bool(valid.any())

# ------------------------------------------------------------
# 5) Parse transition declarations from `lines`
# ------------------------------------------------------------
transition_def_text = "\n".join(lines) if isinstance(lines, (list, tuple)) else str(lines)

pairs = re.findall(r'\b(t\d+)\s*=\s*transition\("([^"]+)"\)', transition_def_text)
label2tvar = {label: tvar for tvar, label in pairs}

# ------------------------------------------------------------
# 6) Build transitions list = observed ∪ declared
#     and order by t-number
# ------------------------------------------------------------
declared = set(label2tvar.keys())
all_transitions = declared

def tnum(label):
    tvar = label2tvar.get(label)
    if isinstance(tvar, str) and re.fullmatch(r"t\d+", tvar):
        return int(tvar[1:])
    return 10**9

transitions = sorted(all_transitions, key=lambda x: (tnum(x), str(x).lower()))

# ------------------------------------------------------------
# 7) Build table with t# in 3rd column
# ------------------------------------------------------------
rows = []
for idx, t in enumerate(transitions, start=1):
    row = {
        "Transition_ID": idx,
        "Transition": t,
        "Associated_Transition_Names": label2tvar.get(t, "-")
    }

    for dim_name in multi_source_dimensions:
        row[f"{dim_name}Source"] = "-"


    for dim_name in dim_map.keys():

        # Time special rule
        if dim_name.lower() == "time":
            row[dim_name] = "C" if t in timed_transitions else "-"
            continue
        if dim_name in dynamic_type_groups:
            type_col = "EnergyType"
            sources_for_dim = set(dynamic_type_groups[dim_name])

            sub = df.loc[df["Base_Event"] == t, type_col].astype(str).str.strip()
            used_sources = sorted(set(sub).intersection(sources_for_dim))

            row[dim_name] = "C" if used_sources else "-"

            if dim_name in multi_source_dimensions:
                row[f"{dim_name}Source"] = ", ".join(used_sources) if used_sources else "-"

            continue

        # All other dimensions: C if <Dimension>Type is not NaN
        type_col = dim_type_map.get(dim_name)

        if type_col:
            # EXCEPTION: do not mark Energy for readiness transitions
            if dim_name.lower() == "energy":
                if re.search(r'(_ready$|\sM_ready$)', str(t)):
                    row[dim_name] = "-"
                    continue

            sub = df.loc[df["Base_Event"] == t, type_col]
            row[dim_name] = "C" if has_type(sub) else "-"
        else:
            row[dim_name] = "-"

    rows.append(row)

multidim_transition_table = pd.DataFrame(rows)

# column order
dimension_cols = list(dim_map.keys())
source_cols = [
    f"{dim}Source"
    for dim in dimension_cols
    if dim in multi_source_dimensions
]

ordered_dim_cols = []

for dim in dimension_cols:
    ordered_dim_cols.append(dim)

    if dim in multi_source_dimensions:
        ordered_dim_cols.append(f"{dim}Source")

final_cols = (
    ["Transition_ID", "Transition", "Associated_Transition_Names"]
    + ordered_dim_cols
)
multidim_transition_table = multidim_transition_table[final_cols]


pd.set_option("display.max_rows", None)
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 200)

multidim_transition_table
from graphviz import Digraph
from subprocess import CalledProcessError
from pathlib import Path
import re

def draw_petri_multidim(out_base="06-MDSPN", rankdir="LR", dpi=110):
    """
    Draw the FINAL PN, but transitions are split into bands for each dimension
    (from multidim_transition_table). For each dimension:
        'C' -> white segment
        '-' or anything else -> black segment

    Uses the same places, arcs, inhibitors, and tokens as the FINAL PN.
    """

    # ---------- sanity: multidim table ----------
    if "multidim_transition_table" not in globals():
        raise RuntimeError("multidim_transition_table is not defined.")

    md_table = multidim_transition_table

    # dimension columns = everything except ID / Transition / Associated_Transition_Names
    dim_cols = [
        d for d in dimension_cols
        if d in md_table.columns
    ]

    # map label -> row
    md_by_label = {str(r["Transition"]): r for _, r in md_table.iterrows()}

    # ---------- mappings ----------
    # transitions: label -> tX  (already built earlier)
    tvar2lbl = {v: k for k, v in label2var.items()}

    # places from all place-maps
    place_maps = dict(p_label2var)      # between-event (incl. XOR & FALSE-AND-join places)
    place_maps.update(pI_label2var)     # idle places
    if "pA_label2var" in globals() and pA_label2var:
        place_maps.update(pA_label2var) # ready buffer places
    pvar2lbl = {v: k for k, v in place_maps.items()}

    # classify idle places (for inhibitor-arc rule)
    idle_place_vars = set(pI_label2var.values())

    # ---------- arcs ----------
    def _edges_from_strings(lines):
        edges = []
        for s in lines:
            m = re.findall(r"\(([^,]+),\s*([^)]+)\)", s)
            if m:
                edges.append((m[0][0].strip(), m[0][1].strip()))
        return edges

    E_idle_ready  = _edges_from_strings(arcs_idle_ready)
    E_ready_buf   = _edges_from_strings(arcs_ready_buffer)
    E_active_idle = _edges_from_strings(arcs_active_idle)
    E_between     = _edges_from_strings(arcs_between)
    E_asset_behavior = _edges_from_strings(globals().get("arcs_asset_behavior", []))

    all_edges = E_idle_ready + E_ready_buf + E_active_idle + E_between + E_asset_behavior

    used_vars = set()
    for u, v in all_edges:
        used_vars.add(u)
        used_vars.add(v)

    def _sortvars(seq):
        return sorted(seq, key=lambda x: int(re.sub(r"\D+","", str(x)) or 0))

    used_tvars = [x for x in used_vars if x in tvar2lbl]
    used_pvars = [x for x in used_vars if x in pvar2lbl]

    # ---------- (we keep timed/immediate classification, though colors now come from dimensions) ----------
    timed_labels = set(timed_transitions)

    immediate_labels = set(immediate_transitions)
    ready_labels     = {lbl for lbl in label2var if str(lbl).endswith("_ready")}
    immediate_labels |= ready_labels    # force *_ready to immediate

    def is_immediate(lbl):
        return lbl in immediate_labels

    def is_timed(lbl):
        # if anything is both, we treat it as immediate
        return (lbl in timed_labels) and (lbl not in immediate_labels)

    # ---------- multiplicity dict ----------
    mult_dict = globals().get("arc_multiplicity", {})

    # ---------- inhibitor transitions ----------
    raw_imm = globals().get("estimated_immediate_inhibitors", [])
    if isinstance(raw_imm, (str, bytes)):
        imm_inhib_lbls = {raw_imm.strip("[] '\"")}
    else:
        imm_inhib_lbls = {str(x).strip("[] '\"") for x in raw_imm}

    raw_timed = globals().get("estimated_timed_inhibitor", [])
    if not raw_timed:  # fall back to plural if that's what you used
        raw_timed = globals().get("estimated_timed_inhibitors", [])
    if isinstance(raw_timed, (str, bytes)):
        timed_inhib_lbls = {raw_timed.strip("[] '\"")}
    else:
        timed_inhib_lbls = {str(x).strip("[] '\"") for x in raw_timed}

    inhibitor_labels = imm_inhib_lbls | timed_inhib_lbls
    inhibitor_tvars = {label2var[lbl] for lbl in inhibitor_labels if lbl in label2var}

    inhibitor_edges = []   # list of (place_var, trans_var) for inhibitor arcs
    for u, v in all_edges:
        if u in inhibitor_tvars and v in pvar2lbl:
            p = v
            t = u
            if p not in idle_place_vars:  # ignore idle places as inhibitor sources
                inhibitor_edges.append((p, t))

    # ---------- token counts for places (from places_df.tokens if available) ----------
    place_token_map = {}
    if "places_df" in globals():
        df_places = globals()["places_df"]
        if hasattr(df_places, "columns") and "place_var" in df_places.columns and "tokens" in df_places.columns:
            place_token_map = {str(v): int(t) for v, t in zip(df_places["place_var"], df_places["tokens"])}

    def _num_tokens(p):
        if place_token_map:
            return place_token_map.get(str(p), 0)
        lbl = pvar2lbl.get(p, p)
        return 1 if str(lbl).endswith("_idle") else 0

    # ---------- Graph ----------
    g = Digraph("PN_MDSPN", engine="dot")
    g.attr(rankdir=rankdir, splines="true", dpi=str(dpi),
           overlap="false", concentrate="false", pack="true", packmode="graph",
           nodesep="0.35", ranksep="0.8")
    g.attr("node", fontname="Helvetica", penwidth="1.0")
    g.attr("edge", fontname="Helvetica")

    # ---- Transitions: multidimensional stripes ----
    for t in _sortvars(used_tvars):
        lbl = tvar2lbl.get(t, t)

        # find row in multidim table
        row = md_by_label.get(str(lbl))
        if row is None or not dim_cols:
            # fallback: solid white bar
            cells = '<TR><TD BGCOLOR="white" WIDTH="10" HEIGHT="20"></TD></TR>'
        else:
            # one row per dimension, top to bottom
            # Increase HEIGHT so overall bar height matches the original (~0.8")
            cell_rows = []
            n_dims = max(len(dim_cols), 1)
            cell_height = max(6, int(60 / n_dims))

            for dim in dim_cols:
                val = str(row[dim])
                color = "white" if val == "C" else "black"
                cell_rows.append(
                    f'<TR><TD BGCOLOR="{color}" WIDTH="10" HEIGHT="{cell_height}"></TD></TR>'
                )
            cells = "".join(cell_rows)


        label_html = f'<<TABLE BORDER="0" CELLBORDER="1" CELLSPACING="0">{cells}</TABLE>>'

        g.node(
            t,
            label=label_html,   # vertical stack of dimension segments
            xlabel=lbl,         # human label below/near the bar
            shape="plaintext",  # HTML table shape
            fixedsize="true",   # <-- keep the same height as old transitions
            width="0.25",
            height="0.8"
        )


    # ---- Places: circles with token markings ----
    for p in _sortvars(used_pvars):
        lbl = pvar2lbl.get(p, p)
        n_tok = _num_tokens(p)
        n_tok = int(n_tok) if n_tok else 0

        DOT_THRESHOLD = 3  # <-- set your “check the number” threshold here

        if n_tok <= 0:
            token_label = ""
        elif n_tok <= DOT_THRESHOLD:
            token_label = "●" * n_tok
        else:
            token_label = str(n_tok)
        g.node(
            p,
            label=token_label,   # black circles inside the place
            xlabel=lbl,
            shape="circle",
            style="filled",
            fillcolor="white",
            fixedsize="true",
            width="0.35",
            height="0.35"
        )

    # ---- Normal edges: with multiplicity labels ----
    def _add_edges(edges, color):
        g.attr('edge', color=color)
        for u, v in edges:
            mult = mult_dict.get((u, v), 1)
            if mult > 1:
                g.edge(u, v, label=str(mult))
            else:
                g.edge(u, v)

    _add_edges(E_idle_ready,  "#1f77b4")  # idle → ready
    _add_edges(E_ready_buf,   "#2ca02c")  # ready → buffer / active
    _add_edges(E_active_idle, "#ff7f0e")  # active → idle
    _add_edges(E_between,     "black")    # between events
    _add_edges(E_asset_behavior, "#9467bd")  # integrated asset behavior (incl. XOR & FALSE-AND-joins)

    # ---- Inhibitor arcs (extra overlay, do NOT replace normal arcs) ----
    if inhibitor_edges:
        g.attr('edge', color="black")
        for p, t in inhibitor_edges:
            g.edge(
                p, t,
                arrowhead="odot",
                arrowsize="0.7",
                constraint="false",
                headport="n"
            )

    # ---- render ----
    try:
        png_path = g.render(out_base, format="png", cleanup=True, quiet=True)
        print(f"Saved PNG: {png_path}")
    except CalledProcessError:
        print("PNG render failed; saving SVG fallback.")
        svg_path = g.render(out_base, format="svg", cleanup=True, quiet=True)
        print(f"Saved SVG: {svg_path}")


# ------------------------------------------------------------------
# Build an in-memory table of all cleaned, pooled durations
# ------------------------------------------------------------------
# IMPORTANT FIX (2026-05-28):
# Use the already-cleaned runs produced by model_extraction.py.
# Do NOT reload "Event Log - transformed.csv" here, because that legacy file is
# only a copy of the last transformed log and can make the MTT distributions
# disappear or be based on one batch only.

# ------------------------------------------------------------
# Separate evidence sources for time-distribution extraction
# ------------------------------------------------------------

# Process durations:
# Use completed, structurally valid cases.
_duration_run_source = globals().get("clean_run_lib", None)

if not isinstance(_duration_run_source, dict) or not _duration_run_source:
    _duration_run_source = {1: df}


# Input interarrival times:
# Use every observed arrival, including cases that did not finish
# before the observation horizon.
_arrival_run_source = globals().get("run_lib", None)

if not isinstance(_arrival_run_source, dict) or not _arrival_run_source:
    _arrival_run_source = _duration_run_source


def _md_to_datetime_series(x):
    if pd.api.types.is_datetime64_any_dtype(x):
        return x

    raw = x.astype(str).str.strip()
    parsed = pd.to_datetime(
        raw,
        format="%d-%m-%Y %H:%M:%S:%f",
        dayfirst=True,
        errors="coerce",
    )

    bad = parsed.isna()
    if bad.any():
        parsed2 = pd.to_datetime(raw[bad], dayfirst=True, errors="coerce")
        parsed.loc[bad] = parsed2

    return parsed


def _prepare_duration_df(_df):
    d = _df.copy()

    if "Time_Stamp" in d.columns:
        d["Time_Stamp"] = _md_to_datetime_series(d["Time_Stamp"])

    if "Base_Event" not in d.columns and "Event" in d.columns:
        d["Base_Event"] = d["Event"].astype(str).str.replace(r" (Begin|End)$", "", regex=True)

    if "Phase" not in d.columns and "Event" in d.columns:
        d["Phase"] = d["Event"].astype(str).str.extract(r" (Begin|End)$", expand=False)

    if "ID" in d.columns and "Time_Stamp" in d.columns:
        d = d.sort_values(["ID", "Time_Stamp"], kind="mergesort")

    return d


run_trace_lib = {}
_duration_runs_prepared = {}

for run_id, df_run in _duration_run_source.items():
    if df_run is None or getattr(df_run, "empty", True):
        continue

    d = _prepare_duration_df(df_run)
    _duration_runs_prepared[run_id] = d

    # For the start-event trace, use Begin rows and immediate rows only.
    # End rows must not create duplicated events in the trace.
    trace_df = d[d["Phase"].astype(str).ne("End")].copy()

    def dedup(seq):
        return [e for i, e in enumerate(seq) if i == 0 or e != seq[i-1]]

    if not trace_df.empty:
        traces = (
            trace_df
            .groupby("ID")["Base_Event"]
            .apply(list)
            .apply(dedup)
        )
        run_trace_lib[run_id] = list(traces.apply(tuple))
    else:
        run_trace_lib[run_id] = []

# Prepare the raw, unfiltered runs for input interarrival extraction.
# Process durations still use _duration_runs_prepared.
_arrival_runs_prepared = {}

for run_id, df_run in _arrival_run_source.items():
    if df_run is None or getattr(df_run, "empty", True):
        continue

    _arrival_runs_prepared[run_id] = _prepare_duration_df(df_run)

# Defensive fallback
if not _arrival_runs_prepared:
    _arrival_runs_prepared = dict(_duration_runs_prepared)

# verify single start event, but keep the configured first event fallback if needed
start_events = {tpl[0] for runs in run_trace_lib.values() for tpl in runs if tpl}
if len(start_events) == 1:
    start_event = start_events.pop()
else:
    configured_first_events = globals().get("FIRST_EVENTS", [])
    if isinstance(configured_first_events, str):
        configured_first_events = [configured_first_events]
    configured_first_events = [str(x).strip() for x in configured_first_events if str(x).strip()]
    if len(configured_first_events) == 1:
        start_event = configured_first_events[0]
    else:
        raise RuntimeError(f"Expected single start event, found: {start_events}")

# -----------------------------------------------------------------------------
# 1) COLLECT TIMED DURATIONS FROM clean_run_lib
# -----------------------------------------------------------------------------
# For real process activities with Begin/End pairs, collect the activity duration.
# Only synthetic start/input transitions without Begin/End pairs use inter-arrival.
pooled_durations = defaultdict(list)  # Transition -> [duration samples]
_start_log_means = []

# Recompute real Begin/End-paired labels from the prepared data.
_real_timed_by_pair = set()
for _df in _duration_runs_prepared.values():
    if _df is None or getattr(_df, "empty", True) or "Event" not in _df.columns:
        continue
    _events = _df["Event"].astype(str)
    _beg = set(_events[_events.str.endswith(" Begin")].str.replace(" Begin", "", regex=False))
    _end = set(_events[_events.str.endswith(" End")].str.replace(" End", "", regex=False))
    _real_timed_by_pair.update(_beg.intersection(_end))


def _collect_input_interarrivals_from_raw_run(
    run_df: pd.DataFrame,
    input_event: str,
):
    """
    Collect interarrival samples for one input transition from one raw run.

    Rules:
      - use the unfiltered run;
      - keep one arrival timestamp per case ID;
      - calculate differences only inside the same run;
      - do not combine the end of one run with the beginning of another.
    """
    if (
        run_df is None
        or getattr(run_df, "empty", True)
        or not str(input_event).strip()
    ):
        return []

    d = _prepare_duration_df(run_df)

    if "ID" not in d.columns:
        return []

    selected = d[
        d["Base_Event"]
        .astype(str)
        .str.strip()
        .eq(str(input_event).strip())
    ].copy()

    if selected.empty:
        return []

    # Exclude End rows in case the input transition has lifecycle notation.
    if "Phase" in selected.columns:
        selected = selected[
            selected["Phase"].astype(str).str.strip().ne("End")
        ]

    if selected.empty:
        return []

    selected = selected.dropna(subset=["Time_Stamp"])

    # One input occurrence per case. The earliest occurrence is the arrival.
    arrivals = (
        selected
        .sort_values(["ID", "Time_Stamp"], kind="mergesort")
        .groupby("ID", sort=False)["Time_Stamp"]
        .min()
        .sort_values(kind="mergesort")
    )

    diffs = arrivals.diff().dt.total_seconds().dropna()

    # Zero differences may be valid simultaneous arrivals, but an ordinary
    # continuous distribution cannot be fitted reliably to zero durations.
    # Keep them only if your simulator explicitly supports batch arrivals.
    diffs = diffs[diffs > 0]

    return [float(x) for x in diffs.tolist()]


for t in sorted(set(timed_transitions), key=lambda x: str(x)):
    t = str(t).strip()
    if not t:
        continue

    # Real process transition: use Begin/End duration, including the first real event.
    if t in _real_timed_by_pair:
        for _df in _duration_runs_prepared.values():
            if _df is None or getattr(_df, "empty", True):
                continue

            for _, grp in _df.groupby("ID", sort=False):
                b = (
                    grp[grp["Event"].astype(str).eq(f"{t} Begin")][["Time_Stamp"]]
                    .sort_values("Time_Stamp")
                    .reset_index(drop=True)
                )
                e = (
                    grp[grp["Event"].astype(str).eq(f"{t} End")][["Time_Stamp"]]
                    .sort_values("Time_Stamp")
                    .reset_index(drop=True)
                )

                if len(b) != len(e):
                    # The cleaned log should already avoid this, but do not create
                    # a wrong duration from an unmatched pair.
                    continue

                for i in range(len(b)):
                    ts0 = b.loc[i, "Time_Stamp"]
                    ts1 = e.loc[i, "Time_Stamp"]
                    if pd.isna(ts0) or pd.isna(ts1):
                        continue
                    dur = (ts1 - ts0).total_seconds()
                    if dur >= 0:
                        pooled_durations[t].append(float(dur))

    # Synthetic input transition: use inter-arrival only when no Begin/End exists.
    else:
        # Synthetic input transition:
        # derive interarrival times from every observed raw arrival,
        # not only from cases that completed.
        all_interarrivals = []

        for raw_run_df in _arrival_runs_prepared.values():
            all_interarrivals.extend(
                _collect_input_interarrivals_from_raw_run(
                    raw_run_df,
                    t,
                )
            )

        all_interarrivals = [
            float(x)
            for x in all_interarrivals
            if np.isfinite(float(x)) and float(x) > 0
        ]

        if all_interarrivals:
            pooled_durations[t].extend(all_interarrivals)

            print(
                f"[input timing] {t}: "
                f"samples={len(all_interarrivals)}, "
                f"mean={np.mean(all_interarrivals):.6f} s, "
                f"median={np.median(all_interarrivals):.6f} s, "
                f"source=raw run_lib"
            )

# If the configured input/start transition has no repeated inter-arrival sample,
# keep the old safe default only for that synthetic transition. Do not overwrite
# a real first activity duration such as "Dispensing liquid components".
if start_event and start_event not in _real_timed_by_pair and start_event not in pooled_durations:
    pooled_durations[start_event] = [1.0]

print(
    "[time_distribution] collected duration samples for "
    f"{len(pooled_durations)} timed transitions from clean_run_lib"
)

# -----------------------------------------------------------------------------
# 3) BUILD clean_table FROM pooled_durations (per-log means)
# -----------------------------------------------------------------------------
clean_table = pd.DataFrame({t: pd.Series(v) for t, v in pooled_durations.items()})

# -----------------------------------------------------------------------------
# 4) PREPARE clean_durations DICT FOR FITTING (NO BOUNDARIES)
# -----------------------------------------------------------------------------
clean_durations = {
    t: [float(x) for x in clean_table[t].dropna().tolist()]
    for t in clean_table.columns
}

# -----------------------------------------------------------------------------
# 5) FIT DISTRIBUTIONS (MLE + KS SELECTION)
# -----------------------------------------------------------------------------
def _small_sample_distribution_args(a):
    """Return a non-deterministic distribution for small variable samples.

    With only 2–4 event-log samples, AIC/AICc model selection is not reliable.
    The previous safe fallback used det(mean), which erased the observed
    variation. For small but non-constant samples, use a triangular distribution
    bounded by the observed min/max and with mode at the observed median.

    scipy.stats.triang parameterization:
        triang(c, loc, scale)
    where mode = loc + c * scale.
    """
    a = np.array(a, dtype=float)
    a = a[np.isfinite(a)]

    if a.size == 0:
        return None

    if np.allclose(a, a[0]):
        return '"det", {:.6f}'.format(float(a[0]))

    lo = float(np.min(a))
    hi = float(np.max(a))
    mode = float(np.median(a))

    if np.isclose(hi, lo):
        return '"det", {:.6f}'.format(float(np.mean(a)))

    c = (mode - lo) / (hi - lo)
    c = float(min(max(c, 1e-6), 1.0 - 1e-6))
    scale = hi - lo

    return '"triang", {:.15f}, {:.15f}, {:.15f}'.format(c, lo, scale)


def determine_best_distribution(durations):
    """
    Fit time distributions using the old candidate-family idea, while keeping
    the newer clean_run_lib duration collection.

    Why this version exists:
      - The previous small-sample safety rule made every variable transition
        triangular whenever there were only 2–4 samples.
      - That preserved variability, but it removed the old behavior where the
        best candidate could be exponential, normal, gamma, Weibull, etc.

    Rule:
      - 1 unique duration: deterministic.
      - 2 variable durations: triangular fallback, because no meaningful
        parametric selection is possible.
      - 3–4 variable durations: fit all old candidate distributions and select
        by KS statistic, with AIC as a tie-breaker.
      - 5+ variable durations: use the old MLE + AICc/AIC selection.
    """
    out = {}
    candidate_names = ["expon", "triang", "norm", "lognorm", "gamma", "weibull_min"]
    ks_small_n = int(globals().get("TIME_DISTRIBUTION_KS_SMALL_N", 5))

    def _fit_candidate(name, a):
        dist = getattr(st, name)
        # Keep old fitting behavior: force loc=0 only for positive-shape
        # distributions where negative loc easily creates unrealistic durations.
        if name in {"gamma", "weibull_min", "lognorm"}:
            params = dist.fit(a, floc=0)
        else:
            params = dist.fit(a)
        # Time durations must be nonnegative.
        # Apply this to every timed transition, not only the input.
        try:
            probability_below_zero = float(
                dist.cdf(0.0, *params)
            )
        except Exception:
            return None

        if (
            not np.isfinite(probability_below_zero)
            or probability_below_zero > 1e-6
        ):
            return None
        # Reject invalid log-likelihoods.
        logpdf = dist.logpdf(a, *params)
        loglik = float(np.sum(logpdf))
        if not np.isfinite(loglik):
            return None

        # KS statistic: useful when n is too small for AICc.
        try:
            ks_stat = float(st.kstest(a, name, args=params).statistic)
        except Exception:
            ks_stat = np.inf

        k = len(params)
        n = len(a)
        aic = 2 * k - 2 * loglik
        if (n - k - 1) > 0:
            aicc = aic + (2 * k * (k + 1)) / (n - k - 1)
        else:
            aicc = aic

        if not np.isfinite(aicc):
            aicc = np.inf

        return {
            "name": name,
            "params": params,
            "ks": ks_stat,
            "aic_score": float(aicc),
        }

    for key, vals in durations.items():
        a = np.array(vals, dtype=float)
        a = a[np.isfinite(a)]

        if a.size == 0:
            continue

        # Deterministic only if all observed durations are actually equal.
        if np.allclose(a, a[0]):
            out[key] = f'{key}.set_distribution("det", {float(a[0]):.6f})'
            continue

        # With only two variable values, do not pretend we can distinguish
        # gamma/exponential/normal. Keep variation with triangular fallback.
        if a.size < 3:
            args = _small_sample_distribution_args(a)
            if args is not None:
                out[key] = f'{key}.set_distribution({args})'
            continue

        fitted = []
        for name in candidate_names:
            try:
                res = _fit_candidate(name, a)
                if res is not None:
                    fitted.append(res)
            except Exception:
                continue

        if fitted:
            # Small n: choose by KS, then AIC, then deterministic order.
            # Larger n: choose by AICc/AIC, which matches the old intent.
            if a.size < ks_small_n:
                fitted.sort(key=lambda r: (r["ks"], r["aic_score"], candidate_names.index(r["name"])))
            else:
                fitted.sort(key=lambda r: (r["aic_score"], r["ks"], candidate_names.index(r["name"])))

            best = fitted[0]
            pstr = ", ".join(f"{float(x):.15f}" for x in best["params"])
            out[key] = f'{key}.set_distribution("{best["name"]}", {pstr})'
            continue

        # Last-resort fallback: still preserve variation where possible.
        args = _small_sample_distribution_args(a)
        if args is not None:
            out[key] = f'{key}.set_distribution({args})'

    return out

timed_transitions_distributions = determine_best_distribution(clean_durations)
# Input transitions are special only in sample construction:
# their samples are interarrival times extracted from raw run_lib.
# Their distribution family is selected by the same generic fitting
# procedure used for all other timed transitions.

print("\n=== Selected time distributions ===")
for transition, distribution in sorted(
    timed_transitions_distributions.items()
):
    print(f"{transition}: {distribution}")
# -----------------------------------------------------------------------------
# 6) RETURN ONLY THE DISTRIBUTION PART (no "X.set_distribution")
# -----------------------------------------------------------------------------
def extract_dist_args(s: str) -> str:
    m = re.search(r'set_distribution\((.*)\)\s*$', str(s).strip())
    return m.group(1) if m else str(s).strip()

dist_df = (
    pd.DataFrame({
        "Transition": list(timed_transitions_distributions.keys()),
        "Distribution": [extract_dist_args(v) for v in timed_transitions_distributions.values()]
    })
    .sort_values("Transition")
    .reset_index(drop=True)
)

dist_df
def extract_dist_args(s: str) -> str:
    m = re.search(r'set_distribution\((.*)\)\s*$', str(s).strip())
    return m.group(1) if m else str(s).strip()

dist_map = {}

if "timed_transitions_distributions" in globals():
    for label, line in timed_transitions_distributions.items():
        dist_map[str(label)] = extract_dist_args(line)

# ------------------------------------------------------------
# B) Build map: Transition -> immediate weight
#    Use imm_rows if available (best, since your helper already resolved labels)
# ------------------------------------------------------------
imm_weight_map = {}

if "imm_rows" in globals():
    for _, tvar, w, src, lbl in imm_rows:
        imm_weight_map[str(lbl)] = float(w)

# fallback if needed
elif "weights_immediate" in globals() and isinstance(weights_immediate, pd.DataFrame):
    # try to guess columns
    wcol = next((c for c in weights_immediate.columns if "weight" in c.lower()), None)
    tcol = next((c for c in weights_immediate.columns if c.lower() in ["to", "target", "transition", "label"]), None)

    if wcol and tcol:
        tmp = weights_immediate[[tcol, wcol]].dropna()
        # if duplicates exist, keep the max weight per transition
        imm_weight_map = tmp.groupby(tcol)[wcol].max().to_dict()

# ------------------------------------------------------------
# C) Add 2 new feature columns
# ------------------------------------------------------------
multidim_transition_table = multidim_transition_table.copy()

multidim_transition_table["Distribution"] = "-"
multidim_transition_table["Weight"] = "-"

mask_timed = multidim_transition_table["Transition"].isin(timed_transitions)

# Fill distribution for timed transitions
multidim_transition_table.loc[mask_timed, "Distribution"] = (
    multidim_transition_table.loc[mask_timed, "Transition"]
    .map(dist_map)
    .fillna("-")
)

# Fill weight for immediate transitions (if exists)
multidim_transition_table.loc[~mask_timed, "Weight"] = (
    multidim_transition_table.loc[~mask_timed, "Transition"]
    .map(imm_weight_map)
    .fillna("-")
)

# ------------------------------------------------------------
# C2) Apply integrated asset-behavior metadata
# ------------------------------------------------------------
# Asset behavior is integrated AFTER XOR/FALSE-AND in control_flow_construction.py.
# Here we classify those added transitions in the multidimensional table:
#   - Idle -> Charging: immediate, Battery C, with a condition column
#   - Charging -> Idle: timed, Time C + Battery C, with Rate value
asset_behavior_meta = globals().get("asset_behavior_transition_metadata", {}) or {}

def _md_norm(x):
    return re.sub(r"[^a-z0-9]", "", str(x).lower())

def _md_valid(x):
    s = str(x).strip()
    return s and s not in {"-", "NA", "nan", "None"}

def _md_find_dim_col(dim_name):
    if not _md_valid(dim_name):
        return None

    target = _md_norm(dim_name)

    for c in multidim_transition_table.columns:
        if _md_norm(c) == target:
            return c

    # fallback: if the metadata says BatteryH/L family but table has Battery
    for c in multidim_transition_table.columns:
        if target in _md_norm(c) or _md_norm(c) in target:
            if c not in {"Transition", "Transition_ID", "Associated_Transition_Names", "Distribution", "Weight"}:
                return c

    return None

if asset_behavior_meta:
    if "Condition" not in multidim_transition_table.columns:
        multidim_transition_table["Condition"] = "-"

    for label, meta in asset_behavior_meta.items():
        mask_ab = multidim_transition_table["Transition"].astype(str).eq(str(label))

        if not mask_ab.any():
            continue

        transition_type = str(meta.get("transition_type", "-")).strip().lower()
        dim_name = str(meta.get("dimension", "-")).strip()
        dim_source = str(meta.get("dimension_source", "-")).strip()
        dim_col = _md_find_dim_col(dim_name)

        # Reset only the asset-behavior row dimension flags first.
        for c in list(dim_map.keys()):
            if c in multidim_transition_table.columns:
                multidim_transition_table.loc[mask_ab, c] = "-"

        for c in source_cols:
            if c in multidim_transition_table.columns:
                multidim_transition_table.loc[mask_ab, c] = "-"

        # Time classification.
        if "Time" in multidim_transition_table.columns:
            if transition_type == "timed":
                multidim_transition_table.loc[mask_ab, "Time"] = "C"
            else:
                multidim_transition_table.loc[mask_ab, "Time"] = "-"

        # Distribution / weight.
        if transition_type == "timed":
            dist = meta.get("distribution", "-")
            if _md_valid(dist):
                multidim_transition_table.loc[mask_ab, "Distribution"] = dist
            multidim_transition_table.loc[mask_ab, "Weight"] = "-"
        else:
            wt = meta.get("weight", 1.0)
            multidim_transition_table.loc[mask_ab, "Distribution"] = "-"
            multidim_transition_table.loc[mask_ab, "Weight"] = wt if _md_valid(wt) else 1.0

        # Dimension involvement from condition/rate.
        if dim_col:
            multidim_transition_table.loc[mask_ab, dim_col] = "C"

            source_col = f"{dim_col}Source"
            if source_col in multidim_transition_table.columns and _md_valid(dim_source):
                multidim_transition_table.loc[mask_ab, source_col] = dim_source

            ctype_col = f"{dim_col}_C_Type"
            val_col = f"{dim_col}_Value"

            if ctype_col not in multidim_transition_table.columns:
                multidim_transition_table[ctype_col] = "-"
            if val_col not in multidim_transition_table.columns:
                multidim_transition_table[val_col] = "-"

            impact_type = meta.get("impact_type", "-")
            impact_value = meta.get("impact_value", "-")

            if _md_valid(impact_type) and _md_valid(impact_value):
                multidim_transition_table.loc[mask_ab, ctype_col] = str(impact_type).capitalize()
                multidim_transition_table.loc[mask_ab, val_col] = impact_value

        condition = meta.get("condition", "-")
        if _md_valid(condition):
            multidim_transition_table.loc[mask_ab, "Condition"] = condition



# ------------------------------------------------------------
# C3) Charging distribution rule
# ------------------------------------------------------------
# A charging transition has two dimensions:
#   - Electricity (or the charging interval source): the actual rate contribution.
#   - Battery: the battery that is being charged, because the distribution is
#     "charge", target_level, threshold, battery_rate.
#
# This does not overwrite the Electricity C/rate. It only adds Battery = C
# and BatterySource = BatteryL/BatteryH/etc. for rows whose distribution is charge.
def _md_is_charge_distribution(x):
    s = str(x).strip().lower()
    return s.startswith('"charge"') or s.startswith("'charge'") or s.startswith("charge")


def _md_find_charge_battery_from_meta(label, meta):
    """
    For Charging -> Idle, the timed metadata belongs to Electricity.
    The battery source is found from the matching immediate request transition
    of the same asset, e.g. AGVLow_Idle_to_AGV1_Charging.
    """
    # Direct metadata, if available in future versions.
    for dim_key, source_key in [
        ("condition_family", "condition_source"),
        ("battery_family", "battery_source"),
    ]:
        dim = str(meta.get(dim_key, "-")).strip()
        source = str(meta.get(source_key, "-")).strip()
        if _md_valid(dim) and "battery" in dim.lower():
            return dim, source

    asset = str(meta.get("asset", "")).strip()
    target_state = str(meta.get("target_state", "")).strip().lower()
    source_state = str(meta.get("source_state", "")).strip().lower()

    # Match with the immediate Idle -> Charging transition for the same asset.
    for other_label, other_meta in asset_behavior_meta.items():
        other_asset = str(other_meta.get("asset", "")).strip()

        if asset and other_asset and other_asset != asset:
            continue

        other_type = str(other_meta.get("transition_type", "")).strip().lower()
        other_dim = str(other_meta.get("dimension", "-")).strip()
        other_source = str(other_meta.get("dimension_source", "-")).strip()
        other_target = str(other_meta.get("target_state", "")).strip().lower()

        if (
            other_type == "immediate"
            and _md_valid(other_dim)
            and "battery" in other_dim.lower()
            and "charging" in other_target
        ):
            return other_dim, other_source

    # Last generic fallback: use any detected battery dimension.
    for c in dimension_cols:
        if "battery" in str(c).lower():
            return c, "-"

    return None, None


if asset_behavior_meta:
    for label, meta in asset_behavior_meta.items():
        mask_charge = multidim_transition_table["Transition"].astype(str).eq(str(label))

        if not mask_charge.any():
            continue

        dist_value = multidim_transition_table.loc[mask_charge, "Distribution"].iloc[0] if "Distribution" in multidim_transition_table.columns else meta.get("distribution", "-")
        meta_dist = meta.get("distribution", "-")

        if not (_md_is_charge_distribution(dist_value) or _md_is_charge_distribution(meta_dist)):
            continue

        battery_dim, battery_source = _md_find_charge_battery_from_meta(label, meta)

        if not battery_dim:
            continue

        battery_col = _md_find_dim_col(battery_dim)

        if not battery_col:
            continue

        # Add Battery = C in addition to Electricity = C.
        multidim_transition_table.loc[mask_charge, battery_col] = "C"

        # Mention which battery, when source is available.
        battery_source_col = f"{battery_col}Source"
        if battery_source_col not in multidim_transition_table.columns:
            multidim_transition_table[battery_source_col] = "-"

        if _md_valid(battery_source):
            multidim_transition_table.loc[mask_charge, battery_source_col] = battery_source



# Behavior_Type is intentionally not kept in the MTT.
# Immediate/timed is already visible from Time/Distribution/Weight.
if "Behavior_Type" in multidim_transition_table.columns:
    multidim_transition_table = multidim_transition_table.drop(columns=["Behavior_Type"])

# ------------------------------------------------------------
# D) Reorder columns to place Distribution + Weight right after Time
# ------------------------------------------------------------
cols = list(multidim_transition_table.columns)

time_col = next((c for c in cols if c.lower() == "time"), None)
if time_col:
    # remove if already present elsewhere
    cols_wo = [c for c in cols if c not in ["Distribution", "Weight"]]
    i = cols_wo.index(time_col) + 1
    new_cols = cols_wo[:i] + ["Distribution", "Weight"] + cols_wo[i:]
    multidim_transition_table = multidim_transition_table[new_cols]

pd.set_option("display.max_rows", None)
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 200)

multidim_transition_table
LOG_FOLDER = "Assets Logs"
PATH = globals().get("PATH", Path("Event Log Transformed") / "Event Log - transformed.csv")

# ------------------------------------------------------------
# Helpers
# ------------------------------------------------------------
def to_dt_series(s):
    raw = s.astype(str).str.strip()

    parsed = pd.to_datetime(
        raw,
        format="%d-%m-%Y %H:%M:%S:%f",
        dayfirst=True,
        errors="coerce"
    )

    bad = parsed.isna()
    if bad.any():
        parsed2 = pd.to_datetime(
            raw[bad],
            dayfirst=True,
            errors="coerce"
        )
        parsed.loc[bad] = parsed2

    return parsed

def parse_float(x):
    try:
        return float(str(x).replace(",", ".").strip())
    except Exception:
        return np.nan

def norm_col(c):
    return re.sub(r"[^a-z0-9]", "", str(c).lower())


# ------------------------------------------------------------
# Multi-asset helpers for multidimensional extraction
# ------------------------------------------------------------
_MISSING_ASSET_VALUES = {"", "NA", "N/A", "NAN", "NONE", "NULL", "-"}


def _asset_col_sort_key(col):
    s = str(col).strip()
    compact = re.sub(r"[^A-Za-z0-9]", "", s)

    if compact.lower() in {"asset", "energyasset", "dimensionasset"}:
        return 0

    m = re.fullmatch(
        r"(?:Asset|EnergyAsset|DimensionAsset)(\d+)",
        compact,
        flags=re.IGNORECASE,
    )
    if m:
        return int(m.group(1))

    return 10**9


def _asset_columns_for_dim(frame):
    """
    For multidimensional extraction, prefer EnergyAsset / DimensionAsset columns
    when they exist. Otherwise fall back to Asset columns.
    """
    dimension_asset_cols = []
    normal_asset_cols = []

    for c in frame.columns:
        raw = str(c).strip()
        compact = re.sub(r"[^A-Za-z0-9]", "", raw)

        if (
            compact.lower() in {"energyasset", "dimensionasset"}
            or re.fullmatch(r"(EnergyAsset|DimensionAsset)\d+", compact, flags=re.IGNORECASE)
        ):
            dimension_asset_cols.append(c)
            continue

        if compact.lower() == "asset" or re.fullmatch(r"Asset\d+", compact, flags=re.IGNORECASE):
            normal_asset_cols.append(c)

    if dimension_asset_cols:
        return sorted(dimension_asset_cols, key=_asset_col_sort_key)

    return sorted(normal_asset_cols, key=_asset_col_sort_key)


def _is_real_asset_value(value):
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except Exception:
        pass
    ss = str(value).strip()
    return bool(ss) and ss.upper() not in _MISSING_ASSET_VALUES


def _norm_asset_name(x):
    ss = norm_col(x)
    for suffix in ("equipment", "equip", "eqpt"):
        if ss.endswith(suffix):
            ss = ss[:-len(suffix)]
    return ss


def _process_log_to_asset_long(frame):
    """Explode Asset / Asset1 / Asset2 / ... into one internal Asset column.

    This is used only for dimension calculations and does not change the
    process-control trace.
    """
    asset_cols = _asset_columns_for_dim(frame)
    if not asset_cols:
        return pd.DataFrame(columns=list(frame.columns) + ["Asset"])

    parts = []
    for asset_col in asset_cols:
        tmp = frame.copy()
        tmp["Asset"] = tmp[asset_col].astype(str).str.strip()
        tmp = tmp[tmp["Asset"].apply(_is_real_asset_value)]
        if not tmp.empty:
            parts.append(tmp)

    if not parts:
        return pd.DataFrame(columns=list(frame.columns) + ["Asset"])

    return pd.concat(parts, ignore_index=True)


def _unique_preserve_order(values):
    seen = set()
    out = []
    for v in values:
        ss = str(v).strip()
        if not _is_real_asset_value(ss):
            continue
        if ss not in seen:
            seen.add(ss)
            out.append(ss)
    return out


# ------------------------------------------------------------
# Optional raw-value normalization
# ------------------------------------------------------------
# Some asset logs store charging Electricity stamps in milli-units.
# The rule below fixes only rows that are clearly charging Electricity and
# clearly above the milli-unit threshold. This leaves normal Cell electricity
# rows untouched.
AUTO_SCALE_CHARGING_ELECTRICITY_MILLI = bool(globals().get(
    "AUTO_SCALE_CHARGING_ELECTRICITY_MILLI", True
))
CHARGING_ELECTRICITY_MILLI_THRESHOLD = float(globals().get(
    "CHARGING_ELECTRICITY_MILLI_THRESHOLD", 1000.0
))
CHARGING_ELECTRICITY_MILLI_FACTOR = float(globals().get(
    "CHARGING_ELECTRICITY_MILLI_FACTOR", 1000.0
))


def _normalize_raw_dimension_value(value, source="", event_text=""):
    try:
        v = float(value)
    except Exception:
        return value

    if not AUTO_SCALE_CHARGING_ELECTRICITY_MILLI:
        return v

    src = norm_col(source)
    ev = norm_col(event_text)

    if (
        "electric" in src
        and "charging" in ev
        and abs(v) >= CHARGING_ELECTRICITY_MILLI_THRESHOLD
    ):
        return v / CHARGING_ELECTRICITY_MILLI_FACTOR

    return v


# ------------------------------------------------------------
# Rate normalization helpers
# ------------------------------------------------------------
# The extraction below calculates raw signed rates as:
#     Delta_Value / Duration_s
#
# IMPORTANT:
#   Do not hard-code battery scaling or absolute values here.
#   The sign and magnitude must come from the data.
#
# Example:
#   Battery decreases from 100 to 99.1 over 10 s -> -0.09
#   Electricity increases from 0 to 473.1 over 47.31 s -> +10
#
# If a future dataset intentionally uses another unit, set these from main.py
# explicitly. By default, no scaling and no abs() is applied.
DIM_RATE_SCALE = globals().get("DIM_RATE_SCALE", {})
DIM_RATE_ABS = globals().get("DIM_RATE_ABS", {})


def _rate_family(source):
    s = str(source).strip()
    n = norm_col(s)

    if "battery" in n:
        return "battery"

    if "electric" in n:
        return "electricity"

    return n or "-"


def _apply_rate_units(raw_rate, source):
    if raw_rate is None or pd.isna(raw_rate):
        return np.nan

    fam = _rate_family(source)
    val = float(raw_rate)

    if DIM_RATE_ABS.get(fam, False):
        val = abs(val)

    val *= float(DIM_RATE_SCALE.get(fam, 1.0))
    return val


def _group_dim_source(g, dim_name):
    col = f"{dim_name}Type"

    if col in g.columns and not g.empty:
        vals = [
            str(v).strip()
            for v in g[col].tolist()
            if str(v).strip() not in {"", "-", "NA", "nan", "None"}
        ]

        if vals:
            return vals[0]

    # pandas groupby.apply keeps the group key in g.name
    key = getattr(g, "name", None)

    if isinstance(key, tuple) and len(key) > 0:
        return str(key[-1]).strip()

    if key is not None:
        return str(key).strip()

    return "-"


def _robust_constant_rate(deltas, durs):
    """
    Estimate a rate from interval-level rates, not from one total ratio.

    This avoids small timestamp/value errors or one bad interval pulling the
    extracted MTT rate away from the real constant rate.
    """
    pairs = []

    for d, t in zip(deltas, durs):
        try:
            d = float(d)
            t = float(t)
        except Exception:
            continue

        if not np.isfinite(d) or not np.isfinite(t) or t <= 0:
            continue

        pairs.append(d / t)

    if not pairs:
        return np.nan

    rates = np.array(pairs, dtype=float)

    if len(rates) < 4:
        return float(np.nanmedian(rates))

    med = float(np.nanmedian(rates))
    mad = float(np.nanmedian(np.abs(rates - med)))

    # If rates are almost identical, keep the median.
    if mad <= 1e-12:
        return med

    # Robust outlier filter.
    robust_z = 0.6745 * (rates - med) / mad
    kept = rates[np.abs(robust_z) <= 3.5]

    if len(kept) == 0:
        kept = rates

    return float(np.nanmedian(kept))


def _rate_from_delta_duration(deltas, durs, source):
    if len(deltas) == 0 or len(durs) == 0:
        return np.nan

    raw_rate = _robust_constant_rate(deltas, durs)

    if pd.isna(raw_rate):
        return np.nan

    return _apply_rate_units(raw_rate, source)


def _state_and_label_from_asset_event(event_text):
    """
    Convert asset-log event names into the state used by the core model.

    Examples:
      AGV1 Idle Begin        -> State=Idle,   Label=AGV1 Idle
      Seize AGV1 Begin       -> State=Active, Label=Seize AGV1
      Cell1 Operation Begin  -> State=Active, Label=Cell1 Operation
      AGV1 Charging Begin    -> State=AGV1 Charging, Label=AGV1 Charging
    """
    s = str(event_text).strip()
    m = re.match(r"^(?P<label>.+?)\s+(?P<phase>Begin|End)$", s, flags=re.IGNORECASE)

    if not m:
        return None, None, None

    label = re.sub(r"\s+", " ", m.group("label").strip())
    phase = m.group("phase").title()

    label_norm = norm_col(label)
    words = label.lower().split()

    available_words = {"idle", "ready", "standby", "available"}
    active_patterns = ["active", "operation", "seize", "processing", "busy", "running"]

    if label.lower() in available_words or (words and words[-1] in available_words):
        state = "Idle"
    elif any(p in label_norm for p in active_patterns):
        state = "Active"
    else:
        state = label

    return state, phase, label


def _resolve_asset_names_from_intervals(intervals_df, asset_state_transitions):
    """
    Resolve asset names in asset logs to the asset names used by the core PN.

    This fixes cases like:
      asset log name: CellHigh
      core PN asset:  CELL 1

    It first tries normalized asset-name matching. If that fails, it uses active
    interval labels, e.g. Cell1 Operation ~= Cell 1 Operation.
    """
    if intervals_df.empty or asset_state_transitions.empty:
        return intervals_df

    out = intervals_df.copy()
    core_assets = [str(x).strip() for x in asset_state_transitions["Asset"].dropna().unique()]
    core_by_norm = {_norm_asset_name(a): a for a in core_assets}

    trans_to_asset = {
        norm_col(str(r["Transition"])): str(r["Asset"]).strip()
        for _, r in asset_state_transitions.iterrows()
        if str(r.get("Transition", "")).strip()
    }

    key_to_core = {}

    for key, g in out.groupby("Asset_Key", dropna=False):
        key_s = str(key).strip()
        asset_candidates = [
            str(x).strip()
            for x in g["Asset"].dropna().unique()
            if str(x).strip()
        ]

        resolved = None

        # 1) exact normalized asset match
        for cand in [key_s] + asset_candidates:
            n = _norm_asset_name(cand)
            if n in core_by_norm:
                resolved = core_by_norm[n]
                break

        # 2) active label ~= process transition label
        if resolved is None and "State_Event_Label" in g.columns:
            active_labels = (
                g.loc[g["State"].astype(str).eq("Active"), "State_Event_Label"]
                .dropna()
                .astype(str)
                .tolist()
            )

            for lbl in active_labels:
                n = norm_col(lbl)
                if n in trans_to_asset:
                    resolved = trans_to_asset[n]
                    break

        if resolved is not None:
            key_to_core[key] = resolved

    if key_to_core:
        out["Asset"] = out["Asset_Key"].map(key_to_core).fillna(out["Asset"])

    return out

def find_dim_value_col(cols, dim_name):
    dim_n = norm_col(dim_name)

    preferred = {
        "energy": [
            "EnergyStamp", "Energy", "EnergyC", "EnergyConsumed", "EnergyConsumption"
        ],
        "emission": [
            "EmissionStamp", "Emission", "EmissionC", "EmissionConsumed", "EmissionConsumption",
            "EmmissionStamp", "Emmission", "EmmissionC", "EmmissionConsumed", "EmmissionConsumption"
        ],
        "co2": [
            "CO2Stamp", "CO2", "CO2C", "CO2Consumed", "CO2Consumption",
            "Co2Stamp", "Co2", "CO_2Stamp", "CO_2"
        ],
    }

    for want in preferred.get(dim_n, []):
        for c in cols:
            if norm_col(c) == norm_col(want):
                return c

    for c in cols:
        n = norm_col(c)
        if dim_n in n and "type" not in n and "unit" not in n:
            return c

    return None


def find_dim_type_col(cols, dim_name):
    dim_n = norm_col(dim_name)

    preferred = {
        "energy": ["EnergyType"],
        "emission": ["EmissionType", "EmmissionType"],
        "co2": ["CO2Type", "Co2Type", "CO_2Type"],
    }

    for want in preferred.get(dim_n, []):
        for c in cols:
            if norm_col(c) == norm_col(want):
                return c

    target = f"{dim_n}type"
    for c in cols:
        if norm_col(c) == target:
            return c

    return None


# ------------------------------------------------------------
# 1) Build Asset–State–Transition table from transformed event log
# ------------------------------------------------------------
def build_asset_state_transition_table(path=PATH):
    dfp = pd.read_csv(path, sep=";", dtype=str, na_filter=False)

    out_cols = ["Asset", "State", "Transition"]
    if "Event" not in dfp.columns:
        return pd.DataFrame(columns=out_cols)

    d = _process_log_to_asset_long(dfp)
    if d.empty:
        return pd.DataFrame(columns=out_cols)

    d["_ts"] = to_dt_series(d["Time_Stamp"])

    state = d["Event"].str.extract(r"(Begin|End)$", expand=False)
    d["State"] = state.map({"Begin": "Active", "End": "Idle"})
    d = d[d["State"].notna()].copy()

    if d.empty:
        return pd.DataFrame(columns=out_cols)

    d["Event_Base"] = d["Event"].str.replace(r" (Begin|End)$", "", regex=True)

    glob = d.drop_duplicates(subset=["Asset", "State", "Event_Base"], keep="first")

    out = (
        glob.sort_values("_ts")[["Asset", "State", "Event_Base"]]
            .rename(columns={"Event_Base": "Transition"})
            .reset_index(drop=True)
    )
    return out


asset_state_transitions = build_asset_state_transition_table()


# ------------------------------------------------------------
# 2) Load asset logs
# ------------------------------------------------------------
def load_asset_logs(folder=LOG_FOLDER):
    frames = {}
    for fn in os.listdir(folder):
        if not fn.lower().endswith(".csv"):
            continue
        path = os.path.join(folder, fn)
        d = pd.read_csv(path, sep=";", dtype=str, na_filter=False)

        ren = {}
        for c in d.columns:
            k = norm_col(c)
            if k == "timestamp":
                ren[c] = "Time_Stamp"
            elif k == "event":
                ren[c] = "Event"
            elif k == "asset":
                ren[c] = "Asset"
        if ren:
            d = d.rename(columns=ren)

        key = re.sub(r'^\d+[\.\-_ ]*', '', fn, flags=re.I)
        key = key.replace('event_log_', '').replace('.csv', '').strip().lower()
        key = re.sub(r'[^a-z0-9]+', '_', key).strip('_')

        frames[key] = d

    return frames


asset_dfs = load_asset_logs()

# ------------------------------------------------------------
# 3) Extract Idle/Active Begin->End intervals for any dimension
# ------------------------------------------------------------
def build_process_active_summary(dim_name, path=PATH):
    dfp = pd.read_csv(path, sep=";", dtype=str, na_filter=False)

    out_cols = ["Asset", "State", "Transition", f"{dim_name}Type", f"{dim_name}_C_Type", f"{dim_name}_Value"]

    if "Event" not in dfp.columns or "ID" not in dfp.columns:
        return pd.DataFrame(columns=out_cols)

    value_col = find_dim_value_col(dfp.columns, dim_name)
    type_col  = find_dim_type_col(dfp.columns, dim_name)

    if value_col is None or type_col is None:
        return pd.DataFrame(columns=out_cols)

    d = _process_log_to_asset_long(dfp)
    if d.empty:
        return pd.DataFrame(columns=out_cols)

    d["_ts"] = to_dt_series(d["Time_Stamp"])
    d = d.dropna(subset=["_ts"]).sort_values(["Asset", "ID", "_ts"])

    d["Base_Event"] = d["Event"].astype(str).str.replace(r" (Begin|End)$", "", regex=True)
    d["Phase"] = d["Event"].astype(str).str.extract(r"(Begin|End)$", expand=False)
    d["_value"] = d[value_col].apply(parse_float)
    d["_type"] = d[type_col].astype(str).str.strip()
    d["_value"] = d.apply(
        lambda r: _normalize_raw_dimension_value(
            r.get("_value", np.nan),
            r.get("_type", ""),
            r.get("Event", ""),
        ),
        axis=1,
    )

    paired = []

    for (asset, trans, case_id), g in d.groupby(["Asset", "Base_Event", "ID"], dropna=False):
        b = g[g["Phase"] == "Begin"].sort_values("_ts").reset_index(drop=True)
        e = g[g["Phase"] == "End"].sort_values("_ts").reset_index(drop=True)

        n = min(len(b), len(e))
        for i in range(n):
            ts0 = b.loc[i, "_ts"]
            ts1 = e.loc[i, "_ts"]
            v0  = b.loc[i, "_value"]
            v1  = e.loc[i, "_value"]

            if pd.isna(ts0) or pd.isna(ts1):
                continue

            tb = str(b.loc[i, "_type"]).strip()
            te = str(e.loc[i, "_type"]).strip()

            valid_tb = tb not in ("", "-", "NA", "nan", "None")
            valid_te = te not in ("", "-", "NA", "nan", "None")

            if not (valid_tb and valid_te):
                continue
            if tb != te:
                continue
            if pd.isna(v0) or pd.isna(v1):
                continue

            dur = (ts1 - ts0).total_seconds()
            if dur <= 0:
                continue

            paired.append({
                "Asset": asset,
                "State": "Active",
                "Transition": trans,
                "ID": case_id,
                "Begin_TS": ts0,
                f"{dim_name}Type": tb,
                "Begin_Value": v0,
                "End_Value": v1,
                "Duration_s": dur,
                "Delta_EndBegin": v1 - v0
            })

    paired_df = pd.DataFrame(paired)

    if paired_df.empty:
        return pd.DataFrame(columns=out_cols)

    proc_intervals = paired_df[["Asset", "State", "Transition", f"{dim_name}Type", "Duration_s"]].copy()
    proc_intervals["Delta_Value"] = paired_df["Delta_EndBegin"]

    # For Emission only: if End-Begin is always zero, use successive Begin values
    if dim_name.lower() == "emission":
        if np.isclose(proc_intervals["Delta_Value"].fillna(0).abs().sum(), 0.0):
            rows = []
            for (asset, trans, dtype), g in paired_df.groupby(["Asset", "Transition", f"{dim_name}Type"], dropna=False):
                g = g.sort_values("Begin_TS").reset_index(drop=True)

                for i in range(1, len(g)):
                    prev_begin = g.loc[i - 1, "Begin_Value"]
                    curr_begin = g.loc[i, "Begin_Value"]
                    dur = g.loc[i, "Duration_s"]

                    if pd.isna(prev_begin) or pd.isna(curr_begin) or pd.isna(dur) or dur <= 0:
                        continue

                    delta = curr_begin - prev_begin

                    rows.append({
                        "Asset": asset,
                        "State": "Active",
                        "Transition": trans,
                        f"{dim_name}Type": dtype,
                        "Delta_Value": delta,
                        "Duration_s": dur
                    })

            proc_intervals = pd.DataFrame(rows)

    if proc_intervals.empty:
        return pd.DataFrame(columns=out_cols)

    def classify_proc(g):
        deltas = g["Delta_Value"].dropna().astype(float).to_numpy()
        durs   = g["Duration_s"].dropna().astype(float).to_numpy()
        dim_source = _group_dim_source(g, dim_name)

        if len(deltas) == 0 or len(durs) == 0:
            return pd.Series({f"{dim_name}_C_Type": "-", f"{dim_name}_Value": "-"})

        value = _rate_from_delta_duration(deltas, durs, dim_source)

        if pd.isna(value):
            return pd.Series({f"{dim_name}_C_Type": "-", f"{dim_name}_Value": "-"})

        return pd.Series({f"{dim_name}_C_Type": "Rate", f"{dim_name}_Value": float(value)})

    proc_summary = (
        proc_intervals
        .groupby(["Asset", "State", "Transition", f"{dim_name}Type"], dropna=False)
        .apply(classify_proc)
        .reset_index()
    )

    return proc_summary


def extract_state_intervals(df, asset_key="", dim_name="Energy"):
    if "Time_Stamp" not in df.columns or "Event" not in df.columns:
        return pd.DataFrame()

    value_col = find_dim_value_col(df.columns, dim_name)
    type_col  = find_dim_type_col(df.columns, dim_name)

    d = df.copy()
    d["_ts"] = to_dt_series(d["Time_Stamp"])
    d = d.dropna(subset=["_ts"]).sort_values("_ts", kind="mergesort")

    asset_name = asset_key
    if "Asset" in d.columns:
        non_na = d.loc[d["Asset"].astype(str).str.strip().ne("NA"), "Asset"]
        non_na = non_na[non_na.astype(str).str.strip().ne("")]
        if not non_na.empty:
            asset_name = str(non_na.iloc[0]).strip()

    if value_col:
        d["_value"] = d[value_col].apply(parse_float)
    else:
        d["_value"] = np.nan

    if type_col:
        d["_dim_type"] = d[type_col].astype(str).str.strip()
    else:
        d["_dim_type"] = "-"

    d["_value"] = d.apply(
        lambda r: _normalize_raw_dimension_value(
            r.get("_value", np.nan),
            r.get("_dim_type", ""),
            r.get("Event", ""),
        ),
        axis=1,
    )

    records = []
    open_begin = {}

    for _, row in d.iterrows():
        state, phase, state_label = _state_and_label_from_asset_event(row["Event"])

        if not state:
            continue

        ts = row["_ts"]
        v = row["_value"]
        dtype = str(row.get("_dim_type", "-")).strip()

        if dtype in {"", "NA", "nan", "None"}:
            dtype = "-"

        # Keep a separate open interval per label and dimension source.
        # This prevents Charging Electricity from mixing with Idle Battery.
        key = (state_label, dtype)

        if phase == "Begin":
            open_begin[key] = (state, state_label, ts, v, dtype)

        elif phase == "End" and key in open_begin:
            state0, label0, ts0, v0, dtype0 = open_begin.pop(key)
            dur = (ts - ts0).total_seconds()

            if dur <= 0:
                continue

            delta = np.nan
            if pd.notna(v0) and pd.notna(v):
                delta = v - v0

            records.append({
                "Asset": asset_name,
                "Asset_Key": asset_key,
                f"{dim_name}Type": dtype0,
                "State": state0,
                "State_Event_Label": label0,
                "Begin_TS": ts0,
                "End_TS": ts,
                "Begin_Value": v0,
                "End_Value": v,
                "Delta_Value": delta,
                "Duration_s": dur
            })

    return pd.DataFrame(records)



def build_dimension_table(dim_name):
    intervals_all = []
    for key, d in asset_dfs.items():
        intervals_all.append(extract_state_intervals(d, asset_key=key, dim_name=dim_name))

    intervals_df = pd.concat(intervals_all, ignore_index=True) if intervals_all else pd.DataFrame()

    # Resolve asset-log names to core PN asset names before summarizing rates.
    # This is rate-related only: it lets CellHigh rates feed CELL 1_ready / Cell 1 Operation.
    intervals_df = _resolve_asset_names_from_intervals(intervals_df, asset_state_transitions)

    def classify_type_and_value(g):
        deltas = g["Delta_Value"].dropna().astype(float).to_numpy()
        durs   = g["Duration_s"].dropna().astype(float).to_numpy()
        dim_source = _group_dim_source(g, dim_name)

        if len(deltas) == 0 or len(durs) == 0:
            return pd.Series({f"{dim_name}_C_Type": "-", f"{dim_name}_Value": "-"})

        if len(deltas) < 2:
            value = _rate_from_delta_duration(deltas, durs, dim_source)
            if pd.isna(value):
                return pd.Series({f"{dim_name}_C_Type": "-", f"{dim_name}_Value": "-"})
            return pd.Series({f"{dim_name}_C_Type": "Rate", f"{dim_name}_Value": float(value)})

        mean_abs = abs(float(np.nanmean(deltas))) + 1e-9
        cv = float(np.nanstd(deltas) / mean_abs)

        corr = 0.0
        if len(deltas) >= 3 and np.nanstd(durs) > 0 and np.nanstd(deltas) > 0:
            try:
                corr_val = float(np.corrcoef(deltas, durs)[0, 1])
                corr = abs(corr_val) if np.isfinite(corr_val) else 0.0
            except Exception:
                corr = 0.0

        if corr >= 0.7:
            c_type = "Rate"
        elif cv <= 0.05:
            c_type = "Fixed"
        else:
            c_type = "Rate"

        # Idle is a resource holding state, so keep it as Rate.
        state_name = str(getattr(g, "name", ("", ""))[1]).strip() if isinstance(getattr(g, "name", None), tuple) and len(g.name) > 1 else ""
        if "State" in g.columns and not g.empty:
            state_name = str(g["State"].iloc[0]).strip()

        if state_name == "Idle":
            c_type = "Rate"

        if c_type == "Fixed":
            value = float(np.nanmedian(deltas))
            if DIM_RATE_ABS.get(_rate_family(dim_source), False):
                value = abs(value) * float(DIM_RATE_SCALE.get(_rate_family(dim_source), 1.0))
        else:
            value = _rate_from_delta_duration(deltas, durs, dim_source)

        if pd.isna(value):
            return pd.Series({f"{dim_name}_C_Type": "-", f"{dim_name}_Value": "-"})

        return pd.Series({f"{dim_name}_C_Type": c_type, f"{dim_name}_Value": float(value)})

    # 1) summary from asset logs
    if intervals_df.empty:
        summary = pd.DataFrame(
            columns=["Asset", "State", f"{dim_name}Type", f"{dim_name}_C_Type", f"{dim_name}_Value"]
        )
    else:
        summary = (
            intervals_df
            .groupby(["Asset", "State", f"{dim_name}Type"], dropna=False)
            .apply(classify_type_and_value, include_groups=False)
            .reset_index()
        )

    # 2) create asset_dim_table FIRST
    asset_dim_table = (
        asset_state_transitions
        .merge(summary, on=["Asset", "State"], how="left")
    )

    # 3) fallback for ACTIVE values from transformed process log
    proc_summary = build_process_active_summary(dim_name)
    if not proc_summary.empty:
        print(f"\n=== proc_summary for {dim_name} ===")
        print(proc_summary.to_string(index=False))

    if not proc_summary.empty:
        asset_dim_table = asset_dim_table.merge(
            proc_summary,
            on=["Asset", "State", "Transition"],
            how="left",
            suffixes=("", "__proc")
        )

        for c in [f"{dim_name}Type", f"{dim_name}_C_Type", f"{dim_name}_Value"]:
            proc_c = f"{c}__proc"
            if proc_c in asset_dim_table.columns:
                mask = (
                    asset_dim_table["State"].astype(str).eq("Active")
                    & (
                        asset_dim_table[c].isna()
                        | asset_dim_table[c].astype(str).isin(["-", "", "NA", "nan"])
                    )
                )
                asset_dim_table.loc[mask, c] = asset_dim_table.loc[mask, proc_c]
                asset_dim_table = asset_dim_table.drop(columns=[proc_c])

    # 4) fill blanks
    for c in [f"{dim_name}Type", f"{dim_name}_C_Type", f"{dim_name}_Value"]:
        if c in asset_dim_table.columns:
            asset_dim_table[c] = asset_dim_table[c].fillna("-")

    return asset_dim_table


asset_energy_table = build_dimension_table("Energy")

# Asset logs may introduce the energy dimension even when the process event log
# has EnergyType = NA.  Detect the real source names from asset logs here.
# For INNO this is usually Grid; if the logs say kWh, the dimension becomes kWh.
if "EnergyType" in asset_energy_table.columns:
    _asset_energy_sources = [
        str(v).strip()
        for v in asset_energy_table["EnergyType"].dropna().tolist()
        if str(v).strip() not in {"", "-", "NA", "nan", "None"}
    ]
    _asset_energy_groups = _build_type_groups(_asset_energy_sources)

    for _dim_name, _sources in _asset_energy_groups.items():
        if _dim_name not in dynamic_type_groups:
            dynamic_type_groups[_dim_name] = list(_sources)
        else:
            dynamic_type_groups[_dim_name] = list(dict.fromkeys(list(dynamic_type_groups[_dim_name]) + list(_sources)))

        if _dim_name not in dim_map:
            dim_map[_dim_name] = "EnergyStamp"
        if _dim_name not in dimension_cols:
            dimension_cols.append(_dim_name)
        if _dim_name not in multidim_transition_table.columns:
            multidim_transition_table[_dim_name] = "-"

    multi_source_dimensions = {
        dim for dim, sources in dynamic_type_groups.items()
        if len(sources) > 1
    }
    source_cols = [
        f"{dim}Source"
        for dim in dimension_cols
        if dim in multi_source_dimensions
    ]
    for _source_col in source_cols:
        if _source_col not in multidim_transition_table.columns:
            multidim_transition_table[_source_col] = "-"

    # ------------------------------------------------------------
    # Re-apply asset-behavior metadata after asset-log dimensions
    # such as Grid have been added to the MTT.
    # ------------------------------------------------------------
    if asset_behavior_meta:
        if "Condition" not in multidim_transition_table.columns:
            multidim_transition_table["Condition"] = "-"

        time_col = next(
            (c for c in multidim_transition_table.columns if str(c).strip().lower() == "time"),
            None,
        )

        for label, meta in asset_behavior_meta.items():
            mask_ab = multidim_transition_table["Transition"].astype(str).eq(str(label))

            if not mask_ab.any():
                continue

            transition_type = str(meta.get("transition_type", "-")).strip().lower()
            dim_name = str(meta.get("dimension", "-")).strip()
            dim_source = str(meta.get("dimension_source", "-")).strip()
            dim_col = _md_find_dim_col(dim_name)

            # Time classification
            if time_col:
                if transition_type == "timed":
                    multidim_transition_table.loc[mask_ab, time_col] = "C"
                else:
                    multidim_transition_table.loc[mask_ab, time_col] = "-"

            # Distribution / weight
            if transition_type == "timed":
                dist = meta.get("distribution", "-")
                if _md_valid(dist):
                    multidim_transition_table.loc[mask_ab, "Distribution"] = dist
                multidim_transition_table.loc[mask_ab, "Weight"] = "-"
            else:
                wt = meta.get("weight", 1.0)
                multidim_transition_table.loc[mask_ab, "Distribution"] = "-"
                multidim_transition_table.loc[mask_ab, "Weight"] = wt if _md_valid(wt) else 1.0

            # Dimension impact
            if dim_col:
                multidim_transition_table.loc[mask_ab, dim_col] = "C"

                source_col = f"{dim_col}Source"
                if source_col in multidim_transition_table.columns and _md_valid(dim_source):
                    multidim_transition_table.loc[mask_ab, source_col] = dim_source

                ctype_col = f"{dim_col}_C_Type"
                val_col = f"{dim_col}_Value"

                if ctype_col not in multidim_transition_table.columns:
                    multidim_transition_table[ctype_col] = "-"
                if val_col not in multidim_transition_table.columns:
                    multidim_transition_table[val_col] = "-"

                impact_type = meta.get("impact_type", "-")
                impact_value = meta.get("impact_value", "-")

                if _md_valid(impact_type) and _md_valid(impact_value):
                    multidim_transition_table.loc[mask_ab, ctype_col] = str(impact_type).capitalize()
                    multidim_transition_table.loc[mask_ab, val_col] = impact_value

            condition = meta.get("condition", "-")
            if _md_valid(condition):
                multidim_transition_table.loc[mask_ab, "Condition"] = condition

asset_idle_energy_source = {}

if "EnergyType" in asset_energy_table.columns:
    idle_rows = asset_energy_table[
        asset_energy_table["State"].astype(str).str.strip().eq("Idle")
    ]

    for _, r in idle_rows.iterrows():
        asset = str(r.get("Asset", "")).strip()
        source = str(r.get("EnergyType", "")).strip()

        if asset and source and source not in {"", "-", "NA", "nan", "None"}:
            asset_idle_energy_source[asset] = source
# ------------------------------------------------------------
# Correct READY transitions based on the transition they prepare
# ------------------------------------------------------------
ready_to_active_transition = {}

for arc in arcs_ready_buffer:
    m = re.search(r"output_arc\((t\d+),\s*(pA\d+)\)", arc)
    if not m:
        continue

    ready_tvar, pA_var = m.group(1), m.group(2)

    ready_label = next((k for k, v in label2var.items() if v == ready_tvar), None)
    pA_label = next((k for k, v in pA_label2var.items() if v == pA_var), None)

    if ready_label and pA_label and "_Ready_" in pA_label:
        active_transition = pA_label.split("_Ready_", 1)[1]
        ready_to_active_transition[ready_label] = active_transition


transition_idle_source = {}

if "EnergyType" in asset_energy_table.columns:
    idle_rows = asset_energy_table[
        asset_energy_table["State"].astype(str).str.strip().eq("Idle")
    ]

    for _, rr in idle_rows.iterrows():
        transition = str(rr.get("Transition", "")).strip()
        source = str(rr.get("EnergyType", "")).strip()

        if transition and source and source not in {"", "-", "NA", "nan", "None"}:
            transition_idle_source[transition] = source


ready_mask = multidim_transition_table["Transition"].astype(str).str.contains(r"_ready$", regex=True)

for idx, r in multidim_transition_table[ready_mask].iterrows():
    ready_label = str(r["Transition"])
    # If ready metadata was already added by control_flow_construction.py,
    # do not reset it here.
    if ready_label in asset_behavior_meta:
        continue
    active_transition = ready_to_active_transition.get(ready_label)
    source = transition_idle_source.get(active_transition)

    for dim_name in dynamic_type_groups:
        multidim_transition_table.loc[idx, dim_name] = "-"
        if dim_name in multi_source_dimensions:
            multidim_transition_table.loc[idx, f"{dim_name}Source"] = "-"

    if not source:
        continue

    for dim_name, sources in dynamic_type_groups.items():
        if source in sources:
            multidim_transition_table.loc[idx, dim_name] = "C"
            if dim_name in multi_source_dimensions:
                multidim_transition_table.loc[idx, f"{dim_name}Source"] = source

# ------------------------------------------------------------
# Correct immediate Idle -> ... transitions based on the idle place asset
# Example:
#   AGVHigh_Idle_to_AGV2_Charging gets AGVHigh idle BatteryH rate
#   AGVLow_Idle_to_AGV1_Charging gets AGVLow idle BatteryL rate
# ------------------------------------------------------------
idle_to_mask = multidim_transition_table["Transition"].astype(str).str.contains(
    r"_Idle_to_", regex=True
)

for idx, r in multidim_transition_table[idle_to_mask].iterrows():
    idle_to_label = str(r["Transition"]).strip()

    m_idle = re.match(r"^(.+?)_Idle_to_", idle_to_label)
    if not m_idle:
        continue

    asset = m_idle.group(1).strip()
    source = asset_idle_energy_source.get(asset)

    if not source:
        continue

    for dim_name, sources in dynamic_type_groups.items():
        if source in sources:
            multidim_transition_table.loc[idx, dim_name] = "C"

            if dim_name in multi_source_dimensions:
                multidim_transition_table.loc[idx, f"{dim_name}Source"] = source

# Ensure _ready transitions are marked for Energy if desired
energy_dimension_tables = {}

for dim_name, sources in dynamic_type_groups.items():
    tbl = asset_energy_table.copy()

    if "EnergyType" in tbl.columns:
        tbl = tbl[tbl["EnergyType"].astype(str).str.strip().isin(sources)].copy()

    tbl = tbl.rename(columns={
        "EnergyType": f"{dim_name}Type",
        "Energy_C_Type": f"{dim_name}_C_Type",
        "Energy_Value": f"{dim_name}_Value",
    })

    energy_dimension_tables[dim_name] = tbl

other_dims = [
    d for d in dimension_cols
    if norm_col(d) not in {"time"}
    and d not in dynamic_type_groups
]

asset_other_tables = {}
for d in other_dims:
    asset_other_tables[d] = build_dimension_table(d)
    print(f"\n=== asset_{d}_table ===")
    print(asset_other_tables[d].to_string(index=False))

for d, tbl in asset_other_tables.items():
    print(f"\n=== asset_{d}_table (MAG1/MAG2) ===")
    print(tbl[tbl["Asset"].astype(str).isin(["MAG1", "MAG2"])].to_string(index=False))

# ------------------------------------------------------------
# 4) Merge dimension type/value back into multidim table
# ------------------------------------------------------------
df_process = pd.read_csv(PATH, sep=";", dtype=str, na_filter=False)

if "Base_Event" not in df_process.columns and "Event" in df_process.columns:
    df_process["Base_Event"] = df_process["Event"].str.replace(r" (Begin|End)$", "", regex=True)

# Build Transition -> [Asset1, Asset2, ...] for dimension merge.
# This replaces the old single trans2asset mapping and allows values to be summed
# when more than one asset is involved in the same activity.
df_process_long = _process_log_to_asset_long(df_process)
if not df_process_long.empty and "Base_Event" in df_process_long.columns:
    trans2assets = (
        df_process_long[["Base_Event", "Asset"]]
        .dropna()
        .groupby("Base_Event")["Asset"]
        .agg(_unique_preserve_order)
        .to_dict()
    )
else:
    trans2assets = {}

# Backward-compatible single-asset view for any debug code.
trans2asset = {k: (v[0] if v else None) for k, v in trans2assets.items()}


def merge_dimension_values(md_table, asset_dim_table, dim_name):
    """Merge calculated dimension type/value columns into the MTT.

    Supports Asset / Asset1 / Asset2 / ... by summing values from all assets
    involved in the same process transition. Existing asset-behavior rows
    (_ready and _Idle_to_) keep the previous single-resource behavior.
    """
    m = md_table.copy()

    target_ctype = f"{dim_name}_C_Type"
    target_value = f"{dim_name}_Value"

    if dim_name not in m.columns:
        m[dim_name] = "-"
        if dim_name not in dimension_cols:
            dimension_cols.append(dim_name)
    if target_ctype not in m.columns:
        m[target_ctype] = "-"
    if target_value not in m.columns:
        m[target_value] = "-"

    required = ["Asset", "State", "Transition", target_ctype, target_value]

    if asset_dim_table is None or len(asset_dim_table) == 0:
        lookup = pd.DataFrame(columns=required)
    else:
        tmp = asset_dim_table.copy()

        # Some upstream tables may still use generic Energy_C_Type/Energy_Value names.
        if target_ctype not in tmp.columns and "Energy_C_Type" in tmp.columns:
            tmp = tmp.rename(columns={"Energy_C_Type": target_ctype})
        if target_value not in tmp.columns and "Energy_Value" in tmp.columns:
            tmp = tmp.rename(columns={"Energy_Value": target_value})

        for c in required:
            if c not in tmp.columns:
                tmp[c] = "-"

        lookup = (
            tmp[required]
            .rename(columns={"Transition": "_LookupTransition"})
            .dropna(subset=["Asset", "State", "_LookupTransition"])
            .drop_duplicates(subset=["Asset", "State", "_LookupTransition", target_ctype, target_value])
        )

    if not lookup.empty:
        lookup["_AssetNorm"] = lookup["Asset"].apply(_norm_asset_name)
    else:
        lookup["_AssetNorm"] = []

    tcol = m["Transition"].astype(str)
    is_ready = tcol.str.contains(r"_ready$", regex=True)
    is_idle_to = tcol.str.contains(r"_Idle_to_", regex=True)

    def _is_empty(v):
        return str(v).strip() in {"", "-", "NA", "nan", "None"}

    def _valid_value(v):
        if _is_empty(v):
            return False
        try:
            return np.isfinite(float(v))
        except Exception:
            return False

    def _lookup_rows_for(asset, state, transition=None):
        if lookup.empty or not _is_real_asset_value(asset):
            return lookup.iloc[0:0].copy()

        sub = lookup[
            (lookup["_AssetNorm"] == _norm_asset_name(asset))
            & (lookup["State"].astype(str).str.strip() == str(state).strip())
        ].copy()

        if transition is not None:
            sub = sub[sub["_LookupTransition"].astype(str).str.strip() == str(transition).strip()]

        return sub

    def _combine_rows(rows):
        if rows is None or len(rows) == 0:
            return "-", "-"

        ctypes = []
        values = []
        for _, rr in rows.iterrows():
            ct = str(rr.get(target_ctype, "-")).strip()
            val = rr.get(target_value, "-")
            if _is_empty(ct) or not _valid_value(val):
                continue
            ctypes.append(ct)
            values.append(float(val))

        if not values:
            return "-", "-"

        # Multiple assets in one activity: sum their impacts/rates.
        ctype = "Rate" if any(str(c).lower() == "rate" for c in ctypes) else ctypes[0]
        return ctype, float(np.sum(values))

    for idx, row in m.iterrows():
        label = str(row.get("Transition", "")).strip()
        # Asset-behavior metadata already provides the correct source-state rate.
        # Do not merge asset-table values again, otherwise rates such as
        # Idle_to_Preheat can be doubled.
        meta = asset_behavior_meta.get(label, {})
        if (
            meta
            and _md_valid(meta.get("impact_type", "-"))
            and _md_valid(meta.get("impact_value", "-"))
        ):
            continue

        if bool(is_ready.loc[idx]):
            asset = re.sub(r"_ready$", "", label)
            active_transition = ready_to_active_transition.get(label)
            rows = _lookup_rows_for(asset, "Idle", active_transition)
            if rows.empty:
                rows = _lookup_rows_for(asset, "Idle", None)

        elif bool(is_idle_to.loc[idx]):
            m_idle = re.match(r"^(.+?)_Idle_to_", label)
            asset = m_idle.group(1).strip() if m_idle else ""
            rows = _lookup_rows_for(asset, "Idle", None)


        else:

            assets = trans2assets.get(label, [])

            # Optional generalized controls.

            # If not provided, old behavior is preserved.

            active_fallback_cfg = globals().get("ACTIVE_RATE_FALLBACK_TRANSITIONS", None)

            excluded_cfg = globals().get("EXCLUDE_TRANSITION_ASSETS_FROM_ENERGY", {})

            def _as_set(v):

                if v is None:
                    return set()

                if isinstance(v, str):
                    return {v}

                try:

                    return set(v)

                except TypeError:

                    return {v}

            def _asset_excluded_from_transition_energy(transition_label, asset_name):

                blocked = _as_set(excluded_cfg.get(transition_label))

                return asset_name in blocked or _norm_asset_name(asset_name) in {_norm_asset_name(x) for x in blocked}

            def _active_fallback_allowed(asset_name, transition_label):

                # Preserve old behavior when no config is supplied.

                if active_fallback_cfg is None:
                    return True

                allowed = (

                        active_fallback_cfg.get(asset_name)

                        or active_fallback_cfg.get(_norm_asset_name(asset_name))

                        or []

                )

                if allowed is True or allowed == "*" or allowed == "ALL":
                    return True

                allowed_set = _as_set(allowed)

                return transition_label in allowed_set

            all_rows = []

            for asset in assets:

                if _asset_excluded_from_transition_energy(label, asset):
                    continue

                # First try exact transition-specific value.

                sub = _lookup_rows_for(asset, "Active", label)

                # Use generic Active fallback only if this transition is configured

                # as the real energy-consuming active transition for this asset.

                if sub.empty and _active_fallback_allowed(asset, label):
                    sub = _lookup_rows_for(asset, "Active", None)

                if not sub.empty:
                    all_rows.append(sub)

            rows = pd.concat(all_rows, ignore_index=True) if all_rows else lookup.iloc[0:0].copy()

        ctype, value = _combine_rows(rows)

        if not _is_empty(ctype) and _valid_value(value):
            if _is_empty(m.at[idx, target_ctype]):
                m.at[idx, target_ctype] = ctype
            if _is_empty(m.at[idx, target_value]):
                m.at[idx, target_value] = value
            m.at[idx, dim_name] = "C"

    m[target_ctype] = m[target_ctype].fillna("-")
    m[target_value] = m[target_value].fillna("-")

    cols = list(m.columns)
    if dim_name in cols:
        cols_wo = [c for c in cols if c not in [target_ctype, target_value]]
        i = cols_wo.index(dim_name) + 1
        m = m[cols_wo[:i] + [target_ctype, target_value] + cols_wo[i:]]

    return m


for d, tbl in energy_dimension_tables.items():
    multidim_transition_table = merge_dimension_values(multidim_transition_table, tbl, d)
# ------------------------------------------------------------
# Remove Rate impacts from immediate process-decision transitions.
# Example: NIR Check Accepted / Rejected are routing decisions.
# A Rate on an immediate transition has no meaningful duration.
# ------------------------------------------------------------
if bool(globals().get("REMOVE_RATE_FROM_IMMEDIATE_PROCESS_DECISIONS", True)):

    transition_names = multidim_transition_table["Transition"].astype(str)

    asset_behavior_like = transition_names.str.contains(
        r"(_ready$|_Idle_to_|_Charging_to_|_status_update$)",
        regex=True,
    )

    immediate_process_decision = (
        ~transition_names.isin(timed_transitions)
        & ~asset_behavior_like
    )

    for dim_name in dynamic_type_groups:
        ctype_col = f"{dim_name}_C_Type"
        value_col = f"{dim_name}_Value"

        if ctype_col not in multidim_transition_table.columns:
            continue

        rate_mask = (
            immediate_process_decision
            & multidim_transition_table[ctype_col].astype(str).str.lower().eq("rate")
        )

        multidim_transition_table.loc[rate_mask, dim_name] = "-"
        multidim_transition_table.loc[rate_mask, ctype_col] = "-"
        if value_col in multidim_transition_table.columns:
            multidim_transition_table.loc[rate_mask, value_col] = "-"


for d, tbl in asset_other_tables.items():
    multidim_transition_table = merge_dimension_values(multidim_transition_table, tbl, d)
# Save the Multidimensional Transition Table as a CSV File
out_dir = "output files"
os.makedirs(out_dir, exist_ok=True)

# save
# clean distribution text first
if "Distribution" in multidim_transition_table.columns:
    multidim_transition_table["Distribution"] = (
        multidim_transition_table["Distribution"]
        .astype(str)
        .str.replace('"""', '"', regex=False)
        .str.replace('""', '"', regex=False)
    )

# ------------------------------------------------------------
# FINAL re-apply asset-behavior metadata after all dimension merges
# ------------------------------------------------------------
asset_behavior_meta = globals().get("asset_behavior_transition_metadata", {}) or {}

if asset_behavior_meta:
    if "Condition" not in multidim_transition_table.columns:
        multidim_transition_table["Condition"] = "-"

    time_col = next(
        (c for c in multidim_transition_table.columns if str(c).strip().lower() == "time"),
        None,
    )

    for label, meta in asset_behavior_meta.items():
        mask_ab = multidim_transition_table["Transition"].astype(str).eq(str(label))

        if not mask_ab.any():
            continue

        transition_type = str(meta.get("transition_type", "-")).strip().lower()
        dim_name = str(meta.get("dimension", "-")).strip()
        dim_source = str(meta.get("dimension_source", "-")).strip()

        dim_col = _md_find_dim_col(dim_name)

        if dim_col is None and _md_valid(dim_name):
            dim_col = dim_name
            if dim_col not in multidim_transition_table.columns:
                multidim_transition_table[dim_col] = "-"

        if time_col:
            multidim_transition_table.loc[mask_ab, time_col] = "C" if transition_type == "timed" else "-"

        if transition_type == "timed":
            dist = meta.get("distribution", "-")
            if _md_valid(dist):
                multidim_transition_table.loc[mask_ab, "Distribution"] = dist
            multidim_transition_table.loc[mask_ab, "Weight"] = "-"
        else:
            wt = meta.get("weight", 1.0)
            multidim_transition_table.loc[mask_ab, "Distribution"] = "-"
            multidim_transition_table.loc[mask_ab, "Weight"] = wt if _md_valid(wt) else 1.0

        if dim_col:
            multidim_transition_table.loc[mask_ab, dim_col] = "C"

            source_col = f"{dim_col}Source"
            if source_col in multidim_transition_table.columns and _md_valid(dim_source):
                multidim_transition_table.loc[mask_ab, source_col] = dim_source

            ctype_col = f"{dim_col}_C_Type"
            val_col = f"{dim_col}_Value"

            if ctype_col not in multidim_transition_table.columns:
                multidim_transition_table[ctype_col] = "-"
            if val_col not in multidim_transition_table.columns:
                multidim_transition_table[val_col] = "-"

            impact_type = meta.get("impact_type", "-")
            impact_value = meta.get("impact_value", "-")

            if _md_valid(impact_type) and _md_valid(impact_value):
                multidim_transition_table.loc[mask_ab, ctype_col] = str(impact_type).capitalize()
                multidim_transition_table.loc[mask_ab, val_col] = impact_value

# save as Excel for clean copy/paste
out_path_xlsx = os.path.join(out_dir, "Multidimensional Transition Table.xlsx")
multidim_transition_table.to_excel(out_path_xlsx, index=False)
Path("figs").mkdir(exist_ok=True)
draw_petri_multidim(out_base=str(Path("figs") / "06-MDSPN"))

print("Saved:", out_path_xlsx)


