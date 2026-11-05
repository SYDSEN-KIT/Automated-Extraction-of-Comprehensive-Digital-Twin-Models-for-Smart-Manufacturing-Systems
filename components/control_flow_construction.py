CONTROL_FLOW_VERSION = "PROCESS_EVENT_OFF_V14_CLEANUP_MULTIPLICITY_EXPORT_FIX_2026_07_03"
PROCESS_OFF_POLICY_VERSION = "PROCESS_EVENT_LOG_SIMPLE_DIRECT_IDLE_TRIGGER_V14_CLEANUP_MULTIPLICITY_EXPORT_FIX_2026_07_03"
print(f"[control_flow_construction] process-off version: {PROCESS_OFF_POLICY_VERSION}")
print(f"[control_flow_construction] version: {CONTROL_FLOW_VERSION}")
CONTROL_FLOW_CONSTRUCTION_VERSION = "INO_core_flow_preserved_process_state_skip_2026_05_26_v1"
print(f"[control_flow_construction] version: {CONTROL_FLOW_CONSTRUCTION_VERSION}")

# Refine the SPN model by adding control-flow patterns, for instance:
# a. XOR-split: locate each transition whose traces share an identical prefix but diverge at the next event; merge its outgoing places into one place, then update arcs.
# b.AND-join: verify join conditions: all incoming tokens must be present simultaneously and merge into the correct number of outputs; if not, integrate its input places into one and update arcs.
# c. Weights for immediate transitions
def _dedupe(seq):
    return [e for i, e in enumerate(seq) if i == 0 or e != seq[i-1]]

def _next_counts_from_merged(merged_traces):
    nxt = defaultdict(Counter)
    for tr in sorted(merged_traces):
        seq = _dedupe(list(tr))
        for a, b in zip(seq, seq[1:]):
            nxt[a][b] += 1
    return nxt

def _xor_table_filtered(next_counts, keep_subset):
    rows = []
    for src, ctr in next_counts.items():
        if len(ctr) < 2:
            continue  # not a split
        targets = set(ctr.keys())
        if not targets.issubset(keep_subset):
            continue  # mixed or not the desired class

        items = sorted(ctr.items(), key=lambda kv: (-kv[1], kv[0]))
        rows.append({
            "Source": src,
            "Fanout": len(ctr),
            "NextEvents": ", ".join(dst for dst, _ in items),
            "Counts":     ", ".join(str(c) for _, c in items),
        })

    df = pd.DataFrame(rows, columns=["Source", "Fanout", "NextEvents", "Counts"])
    return df.sort_values(["Fanout", "Source"], ascending=[False, True]).reset_index(drop=True) if not df.empty else df

# --- Build once ---
tr_for_weights = globals().get("merged_traces_weighted", merged_traces)
_transition_next_counts = _next_counts_from_merged(tr_for_weights)

# Timed targets = those that appear Active in the global table (these are base-event labels)
timed_set = set(global_unique_table.loc[global_unique_table["State"] == "Active", "Event"].unique())

# Immediate targets = everything seen as a target that isn't timed
all_targets = {t for ctr in _transition_next_counts.values() for t in ctr.keys()}
immediate_set = all_targets - timed_set

# Do NOT exclude all immediate transitions from FALSE-AND joins.
# Some immediate transitions are valid predecessors of synchronization/join places.
# Only explicitly configured predecessors and detected return/rework edges are excluded.
# Example: NIR Check Rejected is an XOR rework decision, not a synchronization branch.
FALSE_AND_JOIN_EXCLUDED_PREDECESSORS = set(
    globals().get("FALSE_AND_JOIN_EXCLUDED_PREDECESSORS", [])
)

FALSE_AND_JOIN_EXCLUDED_PREDECESSORS = {
    str(x).strip()
    for x in FALSE_AND_JOIN_EXCLUDED_PREDECESSORS
    if str(x).strip()
}

globals()["FALSE_AND_JOIN_EXCLUDED_PREDECESSORS"] = FALSE_AND_JOIN_EXCLUDED_PREDECESSORS

# Final XOR tables (by selections)
xor_timed     = _xor_table_filtered(_transition_next_counts, keep_subset=timed_set)
xor_immediate = _xor_table_filtered(_transition_next_counts, keep_subset=immediate_set)

print("Timed list:", xor_timed)
print("Immediate list:", xor_immediate)
def _pairs(seq):
    return [(seq[i], seq[i+1]) for i in range(len(seq)-1)]

def _uniq(seq):
    seen=set(); out=[]
    for x in seq:
        if x not in seen:
            seen.add(x); out.append(x)
    return out

def _effective_pair_triplets_from_traces(merged_traces):
    pair_triplets = []

    for tr in sorted(merged_traces):
        seq = list(tr)

        for a, b in _pairs(seq):
            if (a, b) in globals().get("PARALLEL_PAIR_REMOVALS", set()):
                continue

            pair_triplets.append((a, b, f"{a}_{b}"))

    for a, b in sorted(globals().get("PARALLEL_PAIR_ADDITIONS", set())):
        pair_triplets.append((a, b, f"{a}_{b}"))

    return _uniq(pair_triplets)


def _base_event(ev: str) -> str:
    return re.sub(r" (Begin|End)$", "", str(ev))

_MISSING_ASSET_VALUES = {"", "NA", "N/A", "NAN", "NONE", "NULL", "-"}


def _is_real_asset_value(value):
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except Exception:
        pass
    s = str(value).strip()
    return bool(s) and s.upper() not in _MISSING_ASSET_VALUES

def _active_event_to_asset_map(global_unique_table):
    """
    Build base-event -> tuple(assets) using Active rows only.
    Multi-asset transitions are preserved.
    """
    out = {}

    for _, r in global_unique_table.iterrows():
        state = str(r["State"]).strip()
        asset = str(r["Asset"]).strip()
        ev = _base_event(str(r["Event"]).strip())

        if state != "Active":
            continue

        if not _is_real_asset_value(asset):
            continue

        out.setdefault(ev, [])
        if asset not in out[ev]:
            out[ev].append(asset)

    return {ev: tuple(assets) for ev, assets in out.items()}


def _append_unique(d, key, value):
    if value is None:
        return
    d.setdefault(key, [])
    if value not in d[key]:
        d[key].append(value)


def _asset_blocks_from_traces(merged_traces, event_to_assets):
    """
    Detect asset occupation blocks for every asset, while keeping assets separate.

    Important rule for multi-asset / parallel cases:
      - The asset ENTERS at the first event in the control-flow block where it appears.
      - The asset LEAVES at the event in that block with the latest End timestamp.

    Why this matters:
      In INNO, Dispensing_cabinet appears in:
        Dispensing liquid components
        Liquid Blending
        Dispensing solid components
      The control-flow trace order would make Dispensing solid components look like
      the last cabinet event, but temporally Liquid Blending ends later. Therefore
      Dispensing_cabinet must return to idle from Liquid Blending, not from
      Dispensing solid components.

    This is generalized for Asset1..AssetN and for any number of assets.
    """

    def _case_sequences_and_end_times_from_clean_runs():
        """
        Build per-case begin-order traces and End timestamps from clean_run_lib.

        Returns:
          case_items = [
            {
              "case_id": ...,
              "seq": [base_event_1, base_event_2, ...],
              "end_time": {base_event: latest_end_timestamp},
            },
            ...
          ]
        """
        case_items = []
        crl = globals().get("clean_run_lib", {})

        if not crl:
            return case_items

        for _run_no, d0 in crl.items():
            d = d0.copy()

            if "Base_Event" not in d.columns:
                d["Base_Event"] = (
                    d["Event"].astype(str).str.replace(r" (Begin|End)$", "", regex=True)
                )

            if "Phase" not in d.columns:
                d["Phase"] = d["Event"].astype(str).str.extract(r" (Begin|End)$", expand=False)

            d = d.sort_values(["ID", "Time_Stamp"], kind="mergesort")

            for case_id, g in d.groupby("ID", sort=False):
                begins = (
                    g[g["Phase"].astype(str).eq("Begin")]
                    .sort_values("Time_Stamp", kind="mergesort")
                    ["Base_Event"]
                    .astype(str)
                    .tolist()
                )

                # Remove consecutive duplicates only; preserve real repeated events.
                seq = _dedupe(begins) if "_dedupe" in globals() else [
                    e for i, e in enumerate(begins) if i == 0 or e != begins[i - 1]
                ]

                end_time = {}
                ends = g[g["Phase"].astype(str).eq("End")].copy()
                for ev, sub in ends.groupby("Base_Event", sort=False):
                    ts = pd.to_datetime(sub["Time_Stamp"], errors="coerce").max()
                    if not pd.isna(ts):
                        end_time[str(ev)] = ts

                case_items.append({
                    "case_id": case_id,
                    "seq": seq,
                    "end_time": end_time,
                })

        return case_items

    def _close_asset_block(first_event, block_events, end_time, first_dict, last_dict, asset):
        if not first_event or not block_events:
            return

        _append_unique(first_dict, asset, first_event)

        # Release from the event in this block that ends latest in real time.
        # If timestamps are missing, fall back to the last event in the block.
        release_event = None
        release_ts = None

        for ev in block_events:
            ts = end_time.get(ev)
            if ts is None or pd.isna(ts):
                continue
            if release_ts is None or ts > release_ts:
                release_ts = ts
                release_event = ev

        if release_event is None:
            release_event = block_events[-1]

        _append_unique(last_dict, asset, release_event)

    asset_block_first_events = {}
    asset_block_last_events = {}

    case_items = _case_sequences_and_end_times_from_clean_runs()

    # Preferred path: use real case traces and timestamps.
    if case_items:
        for item in case_items:
            seq = item["seq"]
            end_time = item["end_time"]

            # all assets appearing in this case sequence
            assets_in_case = sorted({
                asset
                for ev in seq
                for asset in event_to_assets.get(ev, ())
            })

            for asset in assets_in_case:
                open_first = None
                open_events = []

                for ev in seq:
                    assets_now = set(event_to_assets.get(ev, ()))

                    if asset in assets_now:
                        if open_first is None:
                            open_first = ev
                            open_events = []
                        open_events.append(ev)
                    else:
                        if open_first is not None:
                            _close_asset_block(
                                open_first,
                                open_events,
                                end_time,
                                asset_block_first_events,
                                asset_block_last_events,
                                asset,
                            )
                            open_first = None
                            open_events = []

                if open_first is not None:
                    _close_asset_block(
                        open_first,
                        open_events,
                        end_time,
                        asset_block_first_events,
                        asset_block_last_events,
                        asset,
                    )

        return asset_block_first_events, asset_block_last_events

    # Fallback path: no timestamped clean_run_lib available.
    # Keep the old trace-order behavior.
    for tr in sorted(merged_traces):
        seq = _dedupe(list(tr)) if "_dedupe" in globals() else list(tr)

        open_assets = {}
        prev_event = None

        for ev in seq:
            assets_now = set(event_to_assets.get(ev, ()))

            for asset in list(open_assets.keys()):
                if asset not in assets_now:
                    _append_unique(asset_block_last_events, asset, prev_event)
                    del open_assets[asset]

            for asset in sorted(assets_now):
                if asset not in open_assets:
                    open_assets[asset] = ev
                    _append_unique(asset_block_first_events, asset, ev)

            prev_event = ev

        for asset in list(open_assets.keys()):
            _append_unique(asset_block_last_events, asset, prev_event)
            del open_assets[asset]

    return asset_block_first_events, asset_block_last_events


def _next_p_index_from_map(p_label2var):
    """Find next free p# index from an existing place map."""
    nxt = 1
    for v in p_label2var.values():
        m = re.match(r"p(\d+)$", str(v))
        if m:
            nxt = max(nxt, int(m.group(1)) + 1)
    return nxt


def _asset_entry_assets_by_event(asset_block_first_events):
    """Invert {asset: [first_events]} to {first_event: tuple(assets)}."""
    out = defaultdict(list)

    for asset, first_events in asset_block_first_events.items():
        for ev in first_events:
            if asset not in out[ev]:
                out[ev].append(asset)

    return {ev: tuple(assets) for ev, assets in out.items()}


def _safe_label_part(x):
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(x)).strip("_")


def _ready_gate_place_label(prev_event, next_event, asset):
    """Control-flow place dedicated to one asset acquisition before next_event."""
    return f"{prev_event}_{next_event}__{_safe_label_part(asset)}_ready_gate"


def _start_ready_gate_place_label(first_event, asset):
    """Initial-buffer place dedicated to one asset acquisition before first_event."""
    return f"Buffer_to_{first_event}__{_safe_label_part(asset)}_ready_gate"


# ---------- Asset resource policy helpers ----------
# Shared with model_extraction.py.  Re-declare here defensively because this
# file rebuilds arcs after XOR/FALSE-AND.
_ASSET_AVAILABLE_STATE_WORDS = {
    str(x).strip().lower()
    for x in globals().get("ASSET_AVAILABLE_STATES", ["Idle", "Ready", "Standby", "Available"])
}
_ASSET_OFF_STATE_WORDS = {
    str(x).strip().lower()
    for x in globals().get("ASSET_OFF_STATES", ["off"])
}


def _asset_norm_name(x):
    s = re.sub(r"[^a-z0-9]", "", str(x).lower())
    for suffix in ("equipment", "equip", "eqpt"):
        if s.endswith(suffix):
            s = s[:-len(suffix)]
    return s


def _asset_behavior_model_for_asset(asset):
    behaviors = globals().get("ASSET_BEHAVIORS", {}) or {}
    target = _asset_norm_name(asset)
    for raw_asset, model in behaviors.items():
        candidates = [raw_asset]
        try:
            candidates.extend(model.get("aliases", []) or [])
        except Exception:
            pass
        if any(_asset_norm_name(c) == target for c in candidates):
            return model
    return None


def _asset_behavior_states(asset):
    model = _asset_behavior_model_for_asset(asset)
    if not model:
        return []
    try:
        states = [str(st).strip() for st in model.get("states", []) if str(st).strip()]
    except Exception:
        states = []

    # Prefer chronological order from the interval table.
    try:
        intervals = model.get("intervals", None)
        if isinstance(intervals, pd.DataFrame) and not intervals.empty and "State" in intervals.columns:
            ordered = intervals.copy()
            if "Start" in ordered.columns and ordered["Start"].notna().any():
                ordered = ordered.sort_values("Start", kind="mergesort")
            chronological = []
            for st in ordered["State"].dropna().astype(str).tolist():
                st = st.strip()
                if st and st not in chronological:
                    chronological.append(st)
            for st in states:
                if st not in chronological:
                    chronological.append(st)
            if chronological:
                return chronological
    except Exception:
        pass

    return states


def _asset_state_norm(x):
    return str(x).strip().lower()


def _asset_state_is_available_label(state):
    """True for exact available labels and prefixed labels such as 'AGV1 Idle'."""
    s = _asset_state_norm(state)
    words = s.split()
    return s in _ASSET_AVAILABLE_STATE_WORDS or (bool(words) and words[-1] in _ASSET_AVAILABLE_STATE_WORDS)


def _asset_state_is_off_label(state):
    """True for exact off labels and prefixed labels such as 'Machine Off'."""
    s = _asset_state_norm(state)
    words = s.split()
    return s in _ASSET_OFF_STATE_WORDS or (bool(words) and words[-1] in _ASSET_OFF_STATE_WORDS)


def _asset_state_place_label(asset, state):
    safe_state = re.sub(r"[^A-Za-z0-9_]+", "_", str(state).strip()).strip("_")
    return f"{asset}_{safe_state}"


def _asset_initial_state(asset):
    states = _asset_behavior_states(asset)
    return states[0] if states else None


def _asset_available_state(asset):
    for st in _asset_behavior_states(asset):
        if _asset_state_is_available_label(st):
            return st
    return None


def _asset_has_real_idle_state(asset):
    states = _asset_behavior_states(asset)
    if not states:
        return True
    return _asset_available_state(asset) is not None


def _asset_direct_available_state(asset):
    states = _asset_behavior_states(asset)
    if not states or _asset_has_real_idle_state(asset):
        return None

    # Prefer an explicit off state. Accept both 'Off' and prefixed forms
    # such as 'Granulator Eqpt Off'. If a no-idle behavior has no off state,
    # use the first observed state deterministically as the resource place.
    for st in states:
        if _asset_state_is_off_label(st):
            return str(st).strip()
    return str(states[0]).strip() if states else None


def _asset_uses_ready_transition(asset):
    return _asset_direct_available_state(asset) is None


def _asset_resource_place_label(asset):
    direct_state = _asset_direct_available_state(asset)
    if direct_state is not None:
        return _asset_state_place_label(asset, direct_state)
    return f"{asset}_idle"


def _asset_initial_resource_tokens(asset):
    cap = 1
    try:
        cap = max(1, int((globals().get("asset_parallel_capacity", {}) or {}).get(asset, 1)))
    except Exception:
        cap = 1

    states = _asset_behavior_states(asset)
    if not states:
        return cap

    initial_state = _asset_initial_state(asset)
    if initial_state is None:
        return cap

    if _asset_uses_ready_transition(asset):
        available_state = _asset_available_state(asset)
        if available_state is not None and (
            _asset_state_norm(initial_state) == _asset_state_norm(available_state)
            or (_asset_state_is_available_label(initial_state) and _asset_state_is_available_label(available_state))
        ):
            return cap
        return 0

    return cap


globals()["asset_resource_place_label"] = _asset_resource_place_label
globals()["asset_uses_ready_transition"] = _asset_uses_ready_transition
globals()["asset_direct_available_state"] = _asset_direct_available_state
globals()["asset_initial_state"] = _asset_initial_state
globals()["asset_available_state"] = _asset_available_state
globals()["asset_initial_resource_tokens"] = _asset_initial_resource_tokens


def _configured_start_buffer_targets():
    raw = globals().get("BUFFER_TO_FIRST_EVENT", None)
    if raw is None:
        raw = globals().get("Buffer_to_FIRST_EVENT", [])
    if isinstance(raw, str):
        raw = [raw]
    return [str(x).strip() for x in raw if str(x).strip()]


def _ensure_start_buffer_places(p_label2var, label2var):
    """Create the normal initial-buffer place if it is missing.

    The initial process token must remain on Buffer_to_<first_event> and go
    directly to the first process transition. Asset-ready transitions are
    enabled by their idle places and feed their own pA buffers. This preserves
    the original process flow and avoids changing the first edge during the
    XOR/control-flow reconstruction.
    """
    next_p_idx = _next_p_index_from_map(p_label2var)

    for first_event in _configured_start_buffer_targets():
        lbl = f"Buffer_to_{first_event}"
        if lbl not in p_label2var and first_event in label2var:
            p_label2var[lbl] = f"p{next_p_idx}"
            next_p_idx += 1


def build_arcs_with_xor_merge(
    merged_traces,
    global_unique_table,
    label2var,
    p_label2var,
    pI_label2var,
    pA_label2var=None,
    xor_immediate=None
):
    # --- activation info (base events) ---
    activation_events = set(
        global_unique_table.loc[global_unique_table["State"] == "Active", "Event"]
    )

    # Asset blocks:
    # - first event of each block consumes the asset idle token through asset_ready
    # - last event of each block returns the token to asset_idle
    event_to_asset = _active_event_to_asset_map(global_unique_table)

    asset_block_first_events, asset_block_last_events = _asset_blocks_from_traces(
        merged_traces,
        event_to_asset
    )

    entry_assets_by_event = _asset_entry_assets_by_event(asset_block_first_events)
    globals()["asset_entry_assets_by_event"] = entry_assets_by_event

    assets_in_order = [
        str(a).strip() for a in global_unique_table["Asset"].drop_duplicates().tolist()
    ]

    # --- XOR target map from your immediate XOR table ---
    # xor_immediate columns: Source, Fanout, NextEvents, Counts
    xor_targets = defaultdict(set)
    if xor_immediate is not None and not xor_immediate.empty:
        for _, r in xor_immediate.iterrows():
            src = str(r["Source"]).strip()
            nexts = [s.strip() for s in str(r["NextEvents"]).split(",") if s.strip()]
            for n in nexts:
                xor_targets[src].add(n)

    # --- ensure merged XOR places exist in p_label2var ---
    next_p_idx = _next_p_index_from_map(p_label2var)
    for src in xor_targets:
        merged_place_label = f"{src}_XOR"
        if merged_place_label not in p_label2var:
            p_label2var[merged_place_label] = f"p{next_p_idx}"
            next_p_idx += 1

    # --- ensure between-event places exist ---
    # Preserve the original process-flow places for 0/1 entering asset.
    # Create asset-specific ready-gate places only when 2+ assets newly enter
    # the same event and therefore require separate control tokens.
    pair_triplets = _effective_pair_triplets_from_traces(merged_traces)

    for prev_lbl, next_lbl, default_place_lbl in pair_triplets:
        entering_assets = tuple(entry_assets_by_event.get(next_lbl, ()))
        ready_entering_assets = tuple(a for a in entering_assets if _asset_uses_ready_transition(a))

        if len(ready_entering_assets) > 1:
            for asset in ready_entering_assets:
                lbl = _ready_gate_place_label(prev_lbl, next_lbl, asset)
                if lbl not in p_label2var:
                    p_label2var[lbl] = f"p{next_p_idx}"
                    next_p_idx += 1
        else:
            if default_place_lbl not in p_label2var:
                p_label2var[default_place_lbl] = f"p{next_p_idx}"
                next_p_idx += 1

    # --- ensure configured initial buffer places exist ---
    _ensure_start_buffer_places(p_label2var, label2var)

    # --- A) between-event arcs with XOR place merging ---
    arcs_between = []
    seen_between = set()

    # ---------- Initial buffer -> configured first event ----------
    # Keep this identical to model_extraction.py. The process token goes from
    # Buffer_to_<first_event> directly to the first process transition. Asset
    # readiness for the first event is represented by idle -> ready -> pA -> event.
    for first_event in _configured_start_buffer_targets():
        buffer_label = f"Buffer_to_{first_event}"
        p_var = p_label2var.get(buffer_label)
        t_first = label2var.get(first_event)

        if not p_var or not t_first:
            continue

        s = f"input_arc({p_var}, {t_first})"
        if s not in seen_between:
            arcs_between.append(s)
            seen_between.add(s)

    for prev_lbl, next_lbl, default_place_lbl in pair_triplets:
        t_prev = label2var.get(prev_lbl)
        if not t_prev:
            continue

        entering_assets = tuple(entry_assets_by_event.get(next_lbl, ()))
        ready_entering_assets = tuple(a for a in entering_assets if _asset_uses_ready_transition(a))

        if len(ready_entering_assets) > 1:
            # 2+ assets that really use ready transitions newly enter next_lbl:
            # split the control token into one ready-gate place per ready asset.
            for asset in ready_entering_assets:
                place_lbl = _ready_gate_place_label(prev_lbl, next_lbl, asset)
                p_var = p_label2var.get(place_lbl)
                t_ready = label2var.get(f"{asset}_ready")

                if not p_var or not t_ready:
                    continue

                s1 = f"output_arc({t_prev}, {p_var})"
                if s1 not in seen_between:
                    arcs_between.append(s1)
                    seen_between.add(s1)

                s2 = f"input_arc({p_var}, {t_ready})"
                if s2 not in seen_between:
                    arcs_between.append(s2)
                    seen_between.add(s2)
        else:
            # 0 or 1 ready-style entering asset: keep the original process place.
            # No-idle/off-on assets never receive a control-flow ready gate; their
            # resource place is connected directly to the process transition below.
            if prev_lbl in xor_targets and next_lbl in xor_targets[prev_lbl]:
                place_lbl = f"{prev_lbl}_XOR"
            else:
                place_lbl = default_place_lbl

            p_var = p_label2var.get(place_lbl)
            if not p_var:
                continue

            s1 = f"output_arc({t_prev}, {p_var})"
            if s1 not in seen_between:
                arcs_between.append(s1)
                seen_between.add(s1)

            if len(ready_entering_assets) == 1:
                asset = ready_entering_assets[0]
                t_next = label2var.get(f"{asset}_ready")
            else:
                t_next = label2var.get(next_lbl)

            if not t_next:
                continue

            s2 = f"input_arc({p_var}, {t_next})"
            if s2 not in seen_between:
                arcs_between.append(s2)
                seen_between.add(s2)

    # --- B) idle → ready AND active → idle ---
    arcs_idle_ready = []
    arcs_active_idle = []
    seen_ir = set()
    seen_ai = set()

    for asset in assets_in_order:
        pI_var = pI_label2var.get(_asset_resource_place_label(asset))

        if _asset_uses_ready_transition(asset):
            t_ready_var = label2var.get(f"{asset}_ready")

            # idle → ready
            if pI_var and t_ready_var:
                s = f"input_arc({pI_var}, {t_ready_var})"
                if s not in seen_ir:
                    arcs_idle_ready.append(s)
                    seen_ir.add(s)
        else:
            # Asset behavior has no idle/standby state, e.g. off/on equipment:
            # available/off place directly enables the process transition.
            for first_event in asset_block_first_events.get(asset, []):
                t_first_var = label2var.get(first_event)
                if pI_var and t_first_var:
                    s = f"input_arc({pI_var}, {t_first_var})"
                    if s not in seen_ir:
                        arcs_idle_ready.append(s)
                        seen_ir.add(s)

        # last event of each asset block → resource place
        for release_event in asset_block_last_events.get(asset, []):
            t_release_var = label2var.get(release_event)

            if t_release_var and pI_var:
                s = f"output_arc({t_release_var}, {pI_var})"
                if s not in seen_ai:
                    arcs_active_idle.append(s)
                    seen_ai.add(s)

    # --- C) ready-buffer arcs: ready → pA# → activation ---
    arcs_ready_buffer = []
    if pA_label2var:
        seen_rb = set()
        for asset in assets_in_order:
            if not _asset_uses_ready_transition(asset):
                continue
            for act in asset_block_first_events.get(asset, []):
                t_ready = label2var.get(f"{asset}_ready")
                t_active = label2var.get(act)
                pA_var = pA_label2var.get(f"{asset}_Ready_{act}")

                if t_ready and pA_var:
                    s = f"output_arc({t_ready}, {pA_var})"
                    if s not in seen_rb:
                        arcs_ready_buffer.append(s)
                        seen_rb.add(s)

                if pA_var and t_active:
                    s = f"input_arc({pA_var}, {t_active})"
                    if s not in seen_rb:
                        arcs_ready_buffer.append(s)
                        seen_rb.add(s)

    all_arc_lines = arcs_idle_ready + arcs_ready_buffer + arcs_active_idle + arcs_between
    return arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between, all_arc_lines


def _edges_from_strings(lines):
    edges=[]
    for s in lines:
        m = re.findall(r'\(([^,]+),\s*([^)]+)\)', s)
        if m:
            edges.append((m[0][0].strip(), m[0][1].strip()))
    return edges

def _used_place_labels(all_arc_lines, p_map):
    """Return place-labels actually referenced by arcs, using label->var map."""
    rev = {v:k for k,v in p_map.items()}  # var -> label
    used_vars = set()
    for u,v in _edges_from_strings(all_arc_lines):
        if str(u).startswith("p"): used_vars.add(u)
        if str(v).startswith("p"): used_vars.add(v)
    return {rev[p] for p in used_vars if p in rev}

def show_xor_changes():
    need = ["merged_traces","global_unique_table","label2var","p_label2var","pI_label2var","build_arcs_with_xor_merge"]
    missing = [k for k in need if k not in globals()]
    if missing:
        raise RuntimeError(f"Missing required objects: {missing}")

    pA_arg = pA_label2var if "pA_label2var" in globals() else None

    # --- copies so we don't mutate your working dict ---
    p_base = dict(p_label2var)
    p_xor  = dict(p_label2var)

    # --- baseline (NO XOR merge) ---
    ir_b, rb_b, ai_b, bt_b, all_b = build_arcs_with_xor_merge(
        merged_traces, global_unique_table, label2var,
        p_base, pI_label2var, pA_arg,
        xor_immediate=None
    )

    # --- XOR version ---
    ir_x, rb_x, ai_x, bt_x, all_x = build_arcs_with_xor_merge(
        merged_traces, global_unique_table, label2var,
        p_xor, pI_label2var, pA_arg,
        xor_immediate=xor_immediate if "xor_immediate" in globals() else None
    )

    # --- arc diffs ---
    removed_arcs = sorted(set(all_b) - set(all_x))
    added_arcs   = sorted(set(all_x) - set(all_b))

    # --- place diffs (only places actually USED by arcs) ---
    used_places_b = _used_place_labels(all_b, p_base)
    used_places_x = _used_place_labels(all_x, p_xor)

    removed_places = sorted(used_places_b - used_places_x)
    added_places   = sorted(used_places_x - used_places_b)

    print("=== ADDED PLACES ===")
    print("\n".join(added_places) if added_places else "(none)")

    print("\n=== REMOVED PLACES ===")
    print("\n".join(removed_places) if removed_places else "(none)")

    print("\n=== ADDED ARCS ===")
    print("\n".join(added_arcs) if added_arcs else "(none)")

    print("\n=== REMOVED ARCS ===")
    print("\n".join(removed_arcs) if removed_arcs else "(none)")

    return {
        "p_label2var_base": p_base,
        "p_label2var_xor":  p_xor,
        "arcs_base": all_b,
        "arcs_xor":  all_x,
        "added_places": added_places,
        "removed_places": removed_places,
        "added_arcs": added_arcs,
        "removed_arcs": removed_arcs,
    }


xor_result = show_xor_changes()
def _edges_from_strings(lines):
    """Parse 'output_arc(x, y)' / 'input_arc(x, y)' lines into (x,y) tuples."""
    edges=[]
    for s in lines:
        m = re.findall(r'\(([^,]+),\s*([^)]+)\)', s)
        if m: 
            edges.append((m[0][0].strip(), m[0][1].strip()))
    return edges

def rebuild_after_xor_merge():
    """Recompute arcs with XOR merge and prune unused pair-places from p_label2var."""
    global arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between, all_arc_lines, p_label2var

    # Build fresh arcs with XOR merged places
    arcs_idle_ready, arcs_ready_buffer, arcs_active_idle, arcs_between, all_arc_lines = build_arcs_with_xor_merge(
        merged_traces,
        global_unique_table,
        label2var,
        p_label2var,
        pI_label2var,
        pA_label2var if 'pA_label2var' in globals() else None,
        xor_immediate=xor_immediate if 'xor_immediate' in globals() else None
    )

    # ---- prune stale pair places (e.g., "A_B") that are no longer referenced after merge ----
    rev = {v:k for k,v in p_label2var.items()}  # p# -> label

    used_pvars = set()
    for u,v in _edges_from_strings(arcs_idle_ready + arcs_ready_buffer + arcs_active_idle + arcs_between):
        if u.startswith('p'): used_pvars.add(u)
        if v.startswith('p'): used_pvars.add(v)

    keep_labels = {rev[p] for p in used_pvars if p in rev}
    # Always keep idle places, ready-buffer places, and merged XOR placeholders
    keep_labels |= {
        lbl for lbl in p_label2var
        if (
                lbl.endswith("_idle")
                or "_Ready_" in lbl
                or lbl.endswith("_XOR")
                or str(lbl).startswith("Buffer_to_")
        )
    }

    p_label2var = {lbl: var for lbl, var in p_label2var.items() if lbl in keep_labels}

def draw_petri_xor(out_base="petri_net_XOR_implimented", rankdir="LR", dpi=110):
    # Always rebuild so the figure reflects the latest XOR merge
    rebuild_after_xor_merge()

    # Build inverse maps for labels shown on nodes
    tvar2lbl = {v:k for k,v in label2var.items()}
    place_maps = {}
    place_maps.update(p_label2var)
    place_maps.update(pI_label2var)
    if 'pA_label2var' in globals() and pA_label2var:
        place_maps.update(pA_label2var)
    pvar2lbl = {v:k for k,v in place_maps.items()}

    # Gather used edges and the node vars they reference
    E_idle_ready  = _edges_from_strings(arcs_idle_ready)
    E_ready_buf   = _edges_from_strings(arcs_ready_buffer)
    E_active_idle = _edges_from_strings(arcs_active_idle)
    E_between     = _edges_from_strings(arcs_between)

    used_vars = set()
    for u,v in (E_idle_ready + E_ready_buf + E_active_idle + E_between):
        used_vars.add(u); used_vars.add(v)

    # Partition used vars into transitions vs places (by membership in maps)
    used_tvars = [x for x in used_vars if x in tvar2lbl]
    used_pvars = [x for x in used_vars if x in pvar2lbl]

    g = Digraph("PN_XOR", engine="dot")
    g.attr(rankdir=rankdir, splines="true", dpi=str(dpi),
           overlap="false", concentrate="false", pack="true", packmode="graph",
           nodesep="0.35", ranksep="0.8")

    g.attr("node", fontname="Helvetica", penwidth="1.0")
    g.attr("edge", fontname="Helvetica")

    def _sortvars(vars_):
        return sorted(vars_, key=lambda x: int(re.sub(r'\D+','',x) or 0))

    # ---------- NODES (only part changed) ----------
    # Transitions: tall thin bars, label outside
    for t in _sortvars(used_tvars):
        g.node(
            t,
            label="",                              # no text inside bar
            xlabel=tvar2lbl.get(t, t),            # label outside
            shape="box",
            style="filled",
            fillcolor="#efefef",
            fixedsize="true",
            width="0.15",                         # narrow
            height="0.8"                          # tall
        )

    # Places: circles, label outside
    for p in _sortvars(used_pvars):
        g.node(
            p,
            label="",                              # no text inside
            xlabel=pvar2lbl.get(p, p),             # label outside
            shape="circle",
            style="filled",
            fillcolor="white",
            width="0.45",
            height="0.45"
        )

    # ---------- EDGES (unchanged) ----------
    def _add_edges(edges, color):
        g.attr('edge', color=color)
        for u,v in edges:
            g.edge(u, v)

    _add_edges(E_idle_ready,  "#1f77b4")  # idle → ready
    _add_edges(E_ready_buf,   "#2ca02c")  # ready → buffer → active
    _add_edges(E_active_idle, "#ff7f0e")  # active → idle
    _add_edges(E_between,     "black")    # between pairs (with XOR merge)

    # Save PNG (fallback SVG if needed)
    try:

        png_path = g.render(out_base, format="png", cleanup=True)
        print(f"Saved PNG: {png_path}")
    except CalledProcessError:
        print("PNG renderer failed; saving SVG fallback.")
        svg_path = g.render(out_base, format="svg", cleanup=True)
        print(f"Saved SVG: {svg_path}")

# --- Draw updated figure ---
Path("figs").mkdir(exist_ok=True)
draw_petri_xor(out_base=str(Path("figs") / "03-petri_net_XOR_implimented"))
def expand_xor_weights(xor_df: pd.DataFrame) -> pd.DataFrame:
    """Turn an XOR table into per-selection weights.
       Returns: Source, NextEvent, Count, Total, Fraction, Weight
    """
    cols = ["Source", "NextEvent", "Count", "Total", "Fraction", "Weight"]
    if xor_df is None or xor_df.empty:
        return pd.DataFrame(columns=cols)

    rows = []
    for _, r in xor_df.iterrows():
        src    = str(r["Source"])
        nexts  = [s.strip() for s in str(r["NextEvents"]).split(",") if s.strip()]
        counts = [int(s.strip()) for s in str(r["Counts"]).split(",") if s.strip()]
        if not nexts or len(nexts) != len(counts):
            continue

        total = sum(counts)
        denom = "+".join(str(c) for c in counts)
        for n, c in zip(nexts, counts):
            rows.append({
                "Source":    src,
                "NextEvent": n,
                "Count":     c,
                "Total":     total,
                "Fraction":  f"{c}/{denom}",
                "Weight":    (c / total) if total else 0.0,
            })

    dfw = pd.DataFrame(rows, columns=cols)
    return dfw.sort_values(["Source", "Count"], ascending=[True, False]).reset_index(drop=True)


weights_timed     = expand_xor_weights(xor_timed)
weights_immediate = expand_xor_weights(xor_immediate)

display(weights_timed.style.format({"Weight":"{:.4f}"}))
display(weights_immediate.style.format({"Weight":"{:.4f}"}))
required = ["lines", "merged_traces", "global_unique_table"]
missing = [r for r in required if r not in globals()]
if missing:
    raise RuntimeError(f"Missing required objects: {missing}. Run the earlier cells that define them.")

# ---------- helpers (defined only if missing) ----------
if "_dedupe" not in globals():
    def _dedupe(seq):
        return [e for i, e in enumerate(seq) if i == 0 or e != seq[i-1]]

if "_next_counts_from_merged" not in globals():
    def _next_counts_from_merged(merged_traces):
        nxt = defaultdict(Counter)
        for tr in sorted(merged_traces):
            seq = _dedupe(list(tr))
            for a, b in zip(seq, seq[1:]):
                nxt[a][b] += 1
        return nxt

if "_xor_table_filtered" not in globals():
    def _xor_table_filtered(next_counts, keep_subset):
        rows = []
        for src, ctr in next_counts.items():
            if len(ctr) < 2:
                continue  # not a split
            targets = set(ctr.keys())
            if not targets.issubset(keep_subset):
                continue  # mixed/mismatched
            items = sorted(ctr.items(), key=lambda kv: (-kv[1], kv[0]))
            rows.append({
                "Source": src,
                "Fanout": len(ctr),
                "NextEvents": ", ".join(dst for dst, _ in items),
                "Counts":     ", ".join(str(c) for _, c in items),
            })
        df = pd.DataFrame(rows, columns=["Source", "Fanout", "NextEvents", "Counts"])
        return df.sort_values(["Fanout", "Source"], ascending=[False, True]).reset_index(drop=True) if not df.empty else df

if "_expand_xor_weights" not in globals():
    def _expand_xor_weights(xor_df: pd.DataFrame) -> pd.DataFrame:
        cols = ["Source", "NextEvent", "Count", "Total", "Fraction", "Weight"]
        if xor_df is None or xor_df.empty:
            return pd.DataFrame(columns=cols)
        rows = []
        for _, r in xor_df.iterrows():
            src = str(r["Source"])
            nexts  = [s.strip() for s in str(r["NextEvents"]).split(",") if s.strip()]
            counts = [int(s.strip()) for s in str(r["Counts"]).split(",") if s.strip()]
            if not nexts or not counts or len(nexts) != len(counts):
                continue
            total = sum(counts)
            denom_str = "+".join(str(c) for c in counts)
            for n, c in zip(nexts, counts):
                rows.append({
                    "Source":   src,
                    "NextEvent": n,
                    "Count":     c,
                    "Total":     total,
                    "Fraction":  f"{c}/{denom_str}",
                    "Weight":    (c / total) if total else 0.0,
                })
        dfw = pd.DataFrame(rows, columns=cols)
        return dfw.sort_values(["Source", "Count"], ascending=[True, False]).reset_index(drop=True) if not dfw.empty else dfw

# ---------- ensure weights_immediate (and weights_timed) exist ----------
if "weights_immediate" not in globals():
    # Build counts -> classify targets -> make xor tables -> weights
    _transition_next_counts = _next_counts_from_merged(merged_traces)
    timed_set = set(global_unique_table.loc[global_unique_table["State"] == "Active", "Event"].unique())
    all_targets = {t for ctr in _transition_next_counts.values() for t in ctr.keys()}
    immediate_set = all_targets - timed_set

    xor_immediate = _xor_table_filtered(_transition_next_counts, keep_subset=immediate_set)
    weights_immediate = _expand_xor_weights(xor_immediate)

    # Timed (optional)
    xor_timed = _xor_table_filtered(_transition_next_counts, keep_subset=timed_set)
    weights_timed = _expand_xor_weights(xor_timed)

# ---------- build label -> t# map from your 'lines' list ----------
label2var_from_lines = {}
for ln in lines:
    m = re.match(r'\s*(t\d+)\s*=\s*transition\("(.+)"\)\s*$', ln)
    if m:
        tvar, label = m.group(1), m.group(2)
        label2var_from_lines[label] = tvar

def _weights_to_tvars(weights_df: pd.DataFrame, label2var: dict):
    rows, missing = [], []
    if weights_df is None or weights_df.empty:
        return rows, missing
    for _, r in weights_df.iterrows():
        lbl = str(r["NextEvent"]).strip()
        tvar = label2var.get(lbl)
        if not tvar:
            # fallback: ignore spaces
            lbl_norm = lbl.replace(" ", "")
            tvar = next((v for k, v in label2var.items() if k.replace(" ", "") == lbl_norm), None)
        if not tvar:
            missing.append(lbl)
            continue
        w = float(r["Weight"])
        idx = int(re.sub(r"\D+", "", tvar))
        rows.append((idx, tvar, w, r.get("Source", ""), lbl))
    rows.sort(key=lambda x: x[0])
    return rows, sorted(set(missing))

# ---------- print immediate and (if available) timed mappings ----------
imm_rows, imm_missing = _weights_to_tvars(weights_immediate, label2var_from_lines)
print("# Weights — Immediate (t#: weight)")
for _, tvar, w, src, lbl in imm_rows:
    print(f"{tvar}: {w:.4f}   # {src} → {lbl}")
if imm_missing:
    print("\n# Immediate: labels not found in 'lines':")
    for lbl in imm_missing:
        print("-", lbl)

if "weights_timed" in globals() and isinstance(weights_timed, pd.DataFrame) and not weights_timed.empty:
    timed_rows, timed_missing = _weights_to_tvars(weights_timed, label2var_from_lines)
    print("\n# Weights — Timed (t#: weight)")
    for _, tvar, w, src, lbl in timed_rows:
        print(f"{tvar}: {w:.4f}   # {src} → {lbl}")
    if timed_missing:
        print("\n# Timed: labels not found in 'lines':")
        for lbl in timed_missing:
            print("-", lbl)
else:
    print("\n# Weights — Timed: (none)")
def _dedupe(seq):
    return [e for i, e in enumerate(seq) if i == 0 or e != seq[i-1]]

def _pred_map_from_merged(merged_traces):
    """target -> set(preds) using merged (base-event) traces."""
    preds = defaultdict(set)
    for tr in sorted(merged_traces):
        seq = _dedupe(list(tr))
        for a, b in zip(seq, seq[1:]):
            preds[b].add(a)
    return preds

def _detect_return_edges_for_false_join(merged_traces):
    """
    Detect backward/rework edges.

    Example:
        A -> B -> C -> B

    The edge C -> B is a return/rework edge and should not be treated as a
    normal predecessor for FALSE-AND join detection.
    """
    return_edges = set()

    traces_for_detection = globals().get("merged_traces_weighted", merged_traces)

    for tr in traces_for_detection:
        seq = _dedupe(list(tr))
        seen_before = set()

        for a, b in zip(seq, seq[1:]):
            if b in seen_before:
                return_edges.add((a, b))
            seen_before.add(a)

        if seq:
            seen_before.add(seq[-1])

    return return_edges


def _detect_false_and_joins(merged_traces):
    """
    Return {target: sorted_preds} for targets with >=2 predecessors where
    the target sometimes fires with only a subset of those predecessors present
    since the previous occurrence of the same target or trace start.

    Important:
    - Immediate transitions are allowed as valid FALSE-AND predecessors.
    - Only backward/rework return edges are excluded.
    """
    preds = _pred_map_from_merged(merged_traces)
    false_joins = {}

    excluded_pred_labels = globals().get("FALSE_AND_JOIN_EXCLUDED_PREDECESSORS", set())
    excluded_pred_labels = {
        str(x).strip()
        for x in excluded_pred_labels
        if str(x).strip()
    }

    excluded_edges = set(globals().get("FALSE_AND_JOIN_EXCLUDED_EDGES", set()))
    excluded_edges |= _detect_return_edges_for_false_join(merged_traces)

    for tgt, P in preds.items():
        # Exclude only explicitly excluded predecessor labels and real return/rework edges.
        # Do NOT exclude all immediate transitions.
        P = sorted(
            p for p in P
            if p not in excluded_pred_labels
            and (p, tgt) not in excluded_edges
        )

        if len(P) < 2:
            continue

        is_false = False

        for tr in sorted(merged_traces):
            seq = _dedupe(list(tr))
            if tgt not in seq:
                continue

            last_idx_pred = {p: -1 for p in P}
            last_idx_tgt = -1

            for idx, ev in enumerate(seq):
                if ev in last_idx_pred:
                    last_idx_pred[ev] = idx

                if ev == tgt:
                    avail = {
                        p for p, j in last_idx_pred.items()
                        if j > last_idx_tgt
                    }

                    if 0 < len(avail) < len(P):
                        is_false = True
                        break

                    last_idx_tgt = idx

            if is_false:
                break

        if is_false:
            false_joins[tgt] = P

    return false_joins

def _next_p_index_from_map(p_label2var):
    nxt = 1
    for v in p_label2var.values():
        m = re.match(r"p(\d+)$", str(v))
        if m:
            nxt = max(nxt, int(m.group(1))+1)
    return nxt

def _activation_base_to_ready(global_unique_table):
    """Map process activation labels to their *_ready transition labels when they exist.

    The between-event arcs are built against base process labels, but when the
    target event is the first event of an asset block the actual arc may feed
    the resource transition '<asset>_ready'. FALSE-AND/XOR-join repair must
    therefore look for the actual destination transition used in arcs_between.
    """
    out = {}

    try:
        active = global_unique_table.loc[
            global_unique_table["State"].astype(str).str.strip().eq("Active"),
            ["Asset", "Event"],
        ].copy()
    except Exception:
        return out

    for _, r in active.iterrows():
        asset = str(r.get("Asset", "")).strip()
        ev = _base_event(str(r.get("Event", "")).strip())
        ready_label = f"{asset}_ready"

        # Only map when the ready transition really exists in this model.
        # Off/on assets may not use *_ready and must stay mapped to the process event.
        if ev and ready_label in label2var:
            out.setdefault(ev, ready_label)

    return out


def _find_place_var_for_pair(src_label, dst_label, arcs_between, label2var, p_label2var):
    """
    Find the actual place var p# that currently connects src -> dst in arcs_between,
    accounting for possible XOR-merge (src_XOR).
    """
    t_src = label2var.get(src_label)
    t_dst = label2var.get(dst_label)
    if not (t_src and t_dst):
        return None

    lines_set = set(arcs_between)
    # candidate places to try: src_XOR and src_dst (default)
    candidates = []
    # src_XOR (if exists AND used into t_dst)
    lbl_xor = f"{src_label}_XOR"
    if lbl_xor in p_label2var:
        p = p_label2var[lbl_xor]
        if (f"output_arc({t_src}, {p})" in lines_set) and (f"input_arc({p}, {t_dst})" in lines_set):
            return p
        candidates.append((lbl_xor, p))
    # default pair place
    lbl_default = f"{src_label}_{dst_label}"
    if lbl_default in p_label2var:
        p = p_label2var[lbl_default]
        if (f"output_arc({t_src}, {p})" in lines_set) and (f"input_arc({p}, {t_dst})" in lines_set):
            return p
        candidates.append((lbl_default, p))

    # Fallback: brute scan — a place p that has both arcs with t_src and t_dst
    for lbl, p in p_label2var.items():
        if (f"output_arc({t_src}, {p})" in lines_set) and (f"input_arc({p}, {t_dst})" in lines_set):
            return p

    return None

def apply_false_and_join(false_joins, arcs_between, label2var, p_label2var):
    """
    Repair false AND/XOR-join candidates safely.

    Important safety rules:
      1) Resolve the actual destination transition first.  For resource-gated
         targets this may be '<asset>_ready', not the process transition label.
      2) Do not create a merged join place until at least one predecessor arc is
         actually found and can be replaced.
      3) If no predecessor arcs are found, skip the candidate completely.  This
         prevents orphan places such as
         'AGV1 Transport,AGV2 Transport-FALSE-AND-join'.
    """
    if not false_joins:
        return arcs_between, p_label2var, {
            "added_places": [], "removed_places": [],
            "added_arcs": [], "removed_arcs": [], "modified_targets": []
        }

    lines_set = list(arcs_between)
    act2ready = _activation_base_to_ready(global_unique_table)

    added_arcs, removed_arcs = set(), set()
    added_places, removed_places = set(), set()
    next_p_idx = _next_p_index_from_map(p_label2var)

    def _ensure_place(lbl):
        nonlocal next_p_idx
        if lbl not in p_label2var:
            p_label2var[lbl] = f"p{next_p_idx}"
            next_p_idx += 1
        return p_label2var[lbl]

    def _place_used_in_any_input(p):
        return any(re.search(rf"^input_arc\(\s*{re.escape(p)}\s*,", s) for s in lines_set)

    def _place_used_in_any_output(p):
        return any(re.search(rf"^output_arc\(\s*t\d+\s*,\s*{re.escape(p)}\s*\)", s) for s in lines_set)

    modified_targets = []

    for target, preds in false_joins.items():
        # Try the real destination used by arcs_between first.
        candidate_target_labels = []
        ready_label = act2ready.get(target)
        if ready_label and ready_label in label2var:
            candidate_target_labels.append(ready_label)
        if target in label2var:
            candidate_target_labels.append(target)

        # Deduplicate while preserving order.
        candidate_target_labels = list(dict.fromkeys(candidate_target_labels))
        if not candidate_target_labels:
            continue

        replacements = []  # (src_label, t_src, p_old, t_dst)

        for src in preds:
            t_src = label2var.get(src)
            if not t_src:
                continue

            found = None
            for dst_label in candidate_target_labels:
                p_old = _find_place_var_for_pair(src, dst_label, lines_set, label2var, p_label2var)
                if p_old:
                    found = (src, t_src, p_old, label2var[dst_label])
                    break

            if found:
                replacements.append(found)

        # Critical guard: if the existing predecessor arcs cannot be found,
        # do not create the FALSE-AND/XOR-join place at all.
        if not replacements:
            continue

        # If only one predecessor is found, merging is not useful and can create
        # a partial/inconsistent repair. Leave the original arcs unchanged.
        if len(replacements) < 2:
            continue

        # Use the actual destination transition found in the existing arcs.
        # If a model mixes destinations, keep the first one; this should not
        # happen for a well-formed target.
        t_dst = replacements[0][3]

        join_lbl = f"{','.join(sorted(preds))}-FALSE-AND-join"
        p_join = _ensure_place(join_lbl)
        added_places.add(join_lbl)
        modified_targets.append(target)

        new_in = f"input_arc({p_join}, {t_dst})"
        if new_in not in lines_set:
            lines_set.append(new_in)
            added_arcs.add(new_in)

        for src, t_src, p_old, _actual_t_dst in replacements:
            old_in = f"input_arc({p_old}, {t_dst})"
            if old_in in lines_set:
                removed_arcs.add(old_in)
                lines_set = [s for s in lines_set if s != old_in]

            new_out = f"output_arc({t_src}, {p_join})"
            if new_out not in lines_set:
                lines_set.append(new_out)
                added_arcs.add(new_out)

            still_used_as_input = _place_used_in_any_input(p_old)
            if not still_used_as_input:
                dead_out_pat = re.compile(rf"^output_arc\(\s*t\d+\s*,\s*{re.escape(p_old)}\s*\)$")
                new_lines = []
                for s in lines_set:
                    if dead_out_pat.search(s):
                        removed_arcs.add(s)
                    else:
                        new_lines.append(s)
                lines_set = new_lines

                used_elsewhere = _place_used_in_any_input(p_old) or _place_used_in_any_output(p_old)
                if not used_elsewhere:
                    for lbl, var in list(p_label2var.items()):
                        if var == p_old:
                            removed_places.add(lbl)
                            del p_label2var[lbl]

    seen = set()
    new_arcs_between = []
    for s in lines_set:
        if s not in seen:
            new_arcs_between.append(s)
            seen.add(s)

    changes = {
        "added_places": sorted(added_places),
        "removed_places": sorted(removed_places),
        "added_arcs": sorted(added_arcs),
        "removed_arcs": sorted(removed_arcs),
        "modified_targets": sorted(modified_targets),
    }
    return new_arcs_between, p_label2var, changes
# ============================================================
# Rework-loop repair
# ============================================================
# Problem:
#   If an immediate decision transition returns to an earlier activity,
#   e.g. NIR Check Rejected -> Blending,
#   the returned activity should NOT require the rejection path together
#   with its normal input places.
#
# Rule:
#   1) If the returning activity has one normal process input place:
#        connect the rejection transition to that existing place.
#
#   2) If the returning activity has two or more normal process input places:
#        create an immediate "<Activity> condition" transition.
#        Normal prerequisite places feed the condition transition.
#        The condition transition and the rejection transition both feed
#        one shared gate place before the returned activity.
#
# This creates:
#        normal prerequisites -> Blending condition -> Blending_rework_gate -> Blending
#        NIR Check Rejected ------------------------^
# ============================================================

def _rw_edges_from_strings(lines_):
    edges = []
    for s in lines_:
        m = re.match(r"\s*(input_arc|output_arc)\(([^,]+),\s*([^)]+)\)", str(s))
        if m:
            kind = m.group(1)
            u = m.group(2).strip()
            v = m.group(3).strip()
            edges.append((kind, u, v, s))
    return edges


def _rw_next_t_index(label2var_):
    nums = [
        int(v[1:])
        for v in label2var_.values()
        if isinstance(v, str) and re.fullmatch(r"t\d+", v)
    ]
    return max(nums, default=0) + 1


def _rw_next_p_index(p_label2var_):
    nums = [
        int(v[1:])
        for v in p_label2var_.values()
        if isinstance(v, str) and re.fullmatch(r"p\d+", v)
    ]
    return max(nums, default=0) + 1


def _rw_add_to_global_sequence(name, label):
    seq = globals().get(name, [])

    if isinstance(seq, set):
        seq.add(label)
        globals()[name] = seq
        return

    if isinstance(seq, tuple):
        seq = list(seq)

    if not isinstance(seq, list):
        seq = []

    if label not in seq:
        seq.append(label)

    globals()[name] = seq


def _rw_var_is_used(var, arc_lines):
    for kind, u, v, _s in _rw_edges_from_strings(arc_lines):
        if u == var or v == var:
            return True
    return False


def _rw_delete_place_if_unused(place_var, p_label2var_, arc_lines):
    if _rw_var_is_used(place_var, arc_lines):
        return

    for lbl, var in list(p_label2var_.items()):
        if var == place_var:
            del p_label2var_[lbl]


def _rw_detect_return_edges(merged_traces_):
    """
    Return edges are edges that go back to an activity that already appeared
    earlier in the same trace.

    Example:
        ... Blending -> NIR Check -> NIR Check Rejected -> Blending

    returns:
        ("NIR Check Rejected", "Blending")
    """
    return_edges = set()

    immediate_candidates = set(globals().get("immediate_transitions", set()))
    immediate_candidates |= set(globals().get("immediate_set", set()))

    traces_for_detection = globals().get("merged_traces_weighted", merged_traces_)

    for tr in traces_for_detection:
        seq = _dedupe(list(tr)) if "_dedupe" in globals() else list(tr)
        seen_before = set()

        for a, b in zip(seq, seq[1:]):
            if b in seen_before:
                # Prefer immediate routing/decision transitions as rework sources.
                if (not immediate_candidates) or (a in immediate_candidates):
                    return_edges.add((a, b))

            seen_before.add(a)

        if seq:
            seen_before.add(seq[-1])

    return return_edges


def apply_rework_return_gates(arcs_between_, p_label2var_, label2var_, lines_):
    """
    Repair rework returns such as NIR Check Rejected -> Blending.

    This modifies only process-control arcs in arcs_between.
    It does not touch asset-ready arcs or asset-behavior arcs.
    """
    arc_lines = list(arcs_between_)
    changes = {
        "return_edges": [],
        "added_transitions": [],
        "added_places": [],
        "removed_arcs": [],
        "added_arcs": [],
    }

    tvar2lbl = {v: k for k, v in label2var_.items()}

    return_edges = _rw_detect_return_edges(merged_traces)

    for return_src, target in sorted(return_edges):
        if return_src not in label2var_ or target not in label2var_:
            continue

        t_return = label2var_[return_src]
        t_target = label2var_[target]

        edges = _rw_edges_from_strings(arc_lines)

        # All process-control places currently feeding the target transition.
        input_places = [
            u for kind, u, v, _s in edges
            if kind == "input_arc" and v == t_target and u.startswith("p")
        ]

        input_places = list(dict.fromkeys(input_places))

        if len(input_places) < 2:
            continue

        # Places that are produced by the returning immediate transition.
        return_places = []
        for p in input_places:
            has_return_output = any(
                kind == "output_arc" and u == t_return and v == p
                for kind, u, v, _s in edges
            )
            if has_return_output:
                return_places.append(p)

        if not return_places:
            continue

        normal_places = [p for p in input_places if p not in return_places]

        if not normal_places:
            continue

        changes["return_edges"].append((return_src, target))

        # ----------------------------------------------------
        # Case 1:
        # The returned activity has only one normal process input place.
        # Connect the rejection directly to that earlier place.
        # ----------------------------------------------------
        if len(normal_places) == 1:
            shared_place = normal_places[0]

            for rp in return_places:
                old_out = f"output_arc({t_return}, {rp})"
                old_in = f"input_arc({rp}, {t_target})"
                new_out = f"output_arc({t_return}, {shared_place})"

                if old_out in arc_lines:
                    arc_lines.remove(old_out)
                    changes["removed_arcs"].append(old_out)

                if old_in in arc_lines:
                    arc_lines.remove(old_in)
                    changes["removed_arcs"].append(old_in)

                if new_out not in arc_lines:
                    arc_lines.append(new_out)
                    changes["added_arcs"].append(new_out)

                _rw_delete_place_if_unused(rp, p_label2var_, arc_lines)

            continue

        # ----------------------------------------------------
        # Case 2:
        # The returned activity has two or more normal input places.
        # Create an immediate condition transition before the activity.
        # ----------------------------------------------------
        condition_label = f"{target} condition"
        gate_place_label = f"{target}_rework_gate"

        if condition_label not in label2var_:
            next_t = _rw_next_t_index(label2var_)
            t_condition = f"t{next_t}"
            label2var_[condition_label] = t_condition
            lines_.append(f'{t_condition} = transition("{condition_label}")')

            _rw_add_to_global_sequence("immediate_transitions", condition_label)

            changes["added_transitions"].append(condition_label)
        else:
            t_condition = label2var_[condition_label]

        if gate_place_label not in p_label2var_:
            next_p = _rw_next_p_index(p_label2var_)
            p_gate = f"p{next_p}"
            p_label2var_[gate_place_label] = p_gate
            changes["added_places"].append(gate_place_label)
        else:
            p_gate = p_label2var_[gate_place_label]

        # Normal prerequisite places now feed the condition transition,
        # not the returned activity directly.
        for p in normal_places:
            old_in = f"input_arc({p}, {t_target})"
            new_in = f"input_arc({p}, {t_condition})"

            if old_in in arc_lines:
                arc_lines.remove(old_in)
                changes["removed_arcs"].append(old_in)

            if new_in not in arc_lines:
                arc_lines.append(new_in)
                changes["added_arcs"].append(new_in)

        # Condition transition enables the returned activity through one gate place.
        cond_to_gate = f"output_arc({t_condition}, {p_gate})"
        gate_to_target = f"input_arc({p_gate}, {t_target})"

        if cond_to_gate not in arc_lines:
            arc_lines.append(cond_to_gate)
            changes["added_arcs"].append(cond_to_gate)

        if gate_to_target not in arc_lines:
            arc_lines.append(gate_to_target)
            changes["added_arcs"].append(gate_to_target)

        # Returning immediate transition also feeds the same gate place.
        for rp in return_places:
            old_out = f"output_arc({t_return}, {rp})"
            old_in = f"input_arc({rp}, {t_target})"
            new_out = f"output_arc({t_return}, {p_gate})"

            if old_out in arc_lines:
                arc_lines.remove(old_out)
                changes["removed_arcs"].append(old_out)

            if old_in in arc_lines:
                arc_lines.remove(old_in)
                changes["removed_arcs"].append(old_in)

            if new_out not in arc_lines:
                arc_lines.append(new_out)
                changes["added_arcs"].append(new_out)

            _rw_delete_place_if_unused(rp, p_label2var_, arc_lines)

    # Deduplicate while preserving order.
    seen = set()
    cleaned = []
    for s in arc_lines:
        if s not in seen:
            cleaned.append(s)
            seen.add(s)

    return cleaned, p_label2var_, changes

# ---- 1) Detect false AND-joins
false_joins = _detect_false_and_joins(merged_traces)

print("=== FALSE AND-join candidates (target -> predecessors) ===")
if false_joins:
    for tgt, preds in sorted(false_joins.items()):
        print(f"- {tgt}: {', '.join(preds)}")
else:
    print("(none)")

# ---- 2) Apply and print the updates
arcs_between_updated, p_label2var, changes = apply_false_and_join(false_joins, arcs_between, label2var, p_label2var)

print("\n=== REMOVED PLACES ===")
print("\n".join(changes["removed_places"]) if changes["removed_places"] else "(none)")

print("\n=== ADDED PLACES ===")
print("\n".join(changes["added_places"]) if changes["added_places"] else "(none)")

print("\n=== REMOVED ARCS ===")
print("\n".join(changes["removed_arcs"]) if changes["removed_arcs"] else "(none)")

print("\n=== ADDED ARCS ===")
print("\n".join(changes["added_arcs"]) if changes["added_arcs"] else "(none)")

# Replace your in-memory arcs_between with the updated one
arcs_between = arcs_between_updated

# Repair rework loops such as:
# NIR Check Rejected -> Blending
arcs_between, p_label2var, rework_changes = apply_rework_return_gates(
    arcs_between,
    p_label2var,
    label2var,
    lines,
)

print("\n=== REWORK return-gate repair ===")
if rework_changes["return_edges"]:
    print("Return edges repaired:")
    for src, tgt in rework_changes["return_edges"]:
        print(f"- {src} -> {tgt}")
else:
    print("(none)")

print("\nAdded transitions:")
print("\n".join(rework_changes["added_transitions"]) if rework_changes["added_transitions"] else "(none)")

print("\nAdded places:")
print("\n".join(rework_changes["added_places"]) if rework_changes["added_places"] else "(none)")

print("\nRemoved arcs:")
print("\n".join(rework_changes["removed_arcs"]) if rework_changes["removed_arcs"] else "(none)")

print("\nAdded arcs:")
print("\n".join(rework_changes["added_arcs"]) if rework_changes["added_arcs"] else "(none)")

print("\n=== UPDATED between-event arcs (after FALSE AND-join + rework repair) ===")
print("\n".join(arcs_between))


need = ["label2var", "p_label2var", "pI_label2var",
        "arcs_idle_ready", "arcs_ready_buffer", "arcs_active_idle", "arcs_between"]
missing = [k for k in need if k not in globals()]
if missing:
    raise RuntimeError(f"Missing required objects: {missing}. Re-run the previous cells that build them.")

# ---- helpers
def _edges_from_strings(lines):
    edges = []
    for s in lines:
        m = re.findall(r"\(([^,]+),\s*([^)]+)\)", s)
        if m:
            edges.append((m[0][0].strip(), m[0][1].strip()))
    return edges

def _sortvars(seq):
    return sorted(seq, key=lambda x: int(re.sub(r"\D+","",str(x)) or 0))

def draw_petri_false_and(out_base="FALSE-AND-Join", rankdir="LR", dpi=110):
    # Build inverse maps (var -> label)
    tvar2lbl = {v: k for k, v in label2var.items()}

    place_maps = dict(p_label2var)      # between-event (incl. XOR & FALSE-AND-join places)
    place_maps.update(pI_label2var)     # idle places
    if "pA_label2var" in globals() and pA_label2var:
        place_maps.update(pA_label2var) # ready buffer places
    pvar2lbl = {v: k for k, v in place_maps.items()}

    # Collect used edges/vars from current arcs
    E_idle_ready  = _edges_from_strings(arcs_idle_ready)
    E_ready_buf   = _edges_from_strings(arcs_ready_buffer)
    E_active_idle = _edges_from_strings(arcs_active_idle)
    E_between     = _edges_from_strings(arcs_between)

    used_vars = set()
    for u, v in (E_idle_ready + E_ready_buf + E_active_idle + E_between):
        used_vars.add(u); used_vars.add(v)

    used_tvars = [x for x in used_vars if x in tvar2lbl]
    used_pvars = [x for x in used_vars if x in pvar2lbl]

    # Graph
    g = Digraph("PN_FALSE_AND", engine="dot")
    g.attr(rankdir=rankdir, splines="true", dpi=str(dpi),
           overlap="false", concentrate="false", pack="true", packmode="graph",
           nodesep="0.35", ranksep="0.8")
    g.attr("node", fontname="Helvetica", penwidth="1.0")
    g.attr("edge", fontname="Helvetica")

    # ---- Nodes (UPDATED STYLE ONLY) ----
    # Transitions: vertical bars, label outside (xlabel)
    for t in _sortvars(used_tvars):
        g.node(
            t,
            label="",                              # empty inside
            xlabel=tvar2lbl.get(t, t),            # text outside
            shape="box",
            style="filled",
            fillcolor="#efefef",
            fixedsize="true",
            width="0.25",                         # narrow
            height="0.8"                          # tall -> bar
        )

    # Places: circles, label outside (xlabel)
    for p in _sortvars(used_pvars):
        g.node(
            p,
            label="",                              # empty inside
            xlabel=pvar2lbl.get(p, p),            # text outside
            shape="circle",
            style="filled",
            fillcolor="white",
            fixedsize="true",
            width="0.35",
            height="0.35"
        )

    # ---- Edges (unchanged) ----
    def _add_edges(edges, color):
        g.attr('edge', color=color)
        for u, v in edges:
            g.edge(u, v)

    _add_edges(E_idle_ready,  "#1f77b4")  # idle → ready
    _add_edges(E_ready_buf,   "#2ca02c")  # ready → buffer → active
    _add_edges(E_active_idle, "#ff7f0e")  # active → idle
    _add_edges(E_between,     "black")    # between events (incl. XOR & FALSE-AND-join merges)

    # Save PNG (with SVG fallback)
    try:

        png_path = g.render(out_base, format="png", cleanup=True)
        print(f"Saved PNG: {png_path}")
    except CalledProcessError:
        print("PNG render failed; saving SVG fallback.")
        svg_path = g.render(out_base, format="svg", cleanup=True)
        print(f"Saved SVG: {svg_path}")

# ---- draw it
Path("figs").mkdir(exist_ok=True)
draw_petri_false_and(out_base=str(Path("figs") / "04-FALSE-AND-Join_implimented"))

# ============================================================
# Asset behavior integration AFTER core XOR / FALSE-AND logic
# ============================================================
# This adds real asset-behavior places/transitions/arcs only after XOR and FALSE-AND
# are finished. Core control-flow logic is not changed.

from collections import Counter
import json
import math


def _ab_norm(x):
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _ab_clean(x):
    return re.sub(r"\s+", " ", str(x).strip())


def _ab_safe(x):
    return re.sub(r"[^A-Za-z0-9_]+", "_", _ab_clean(x)).strip("_")


ASSET_AVAILABLE_STATE_WORDS = {
    str(x).strip().lower()
    for x in globals().get("ASSET_AVAILABLE_STATES", ["Idle", "Ready", "Standby", "Available"])
}

ASSET_PROCESS_COUPLED_PATTERNS = [
    str(x).strip().lower()
    for x in globals().get(
        "ASSET_PROCESS_COUPLED_STATE_PATTERNS",
        ["Active", "Operation", "Seize", "Processing", "Busy", "Running"]
    )
]


def _ab_is_available_state(state):
    s = _ab_clean(state).lower()
    words = s.split()
    return s in ASSET_AVAILABLE_STATE_WORDS or (bool(words) and words[-1] in ASSET_AVAILABLE_STATE_WORDS)


def _ab_process_event_state_norms():
    """Process-coupled asset states inferred from the process event log.

    If an asset-log state has the same label as a process activity for any
    asset (for example Granulator Eqpt state "Granulation"), it must not be
    added again as a standalone purple asset-behavior transition. The process
    transition already consumes/releases that asset through the normal resource
    arcs.
    """
    norms = set()
    try:
        if "global_unique_table" not in globals():
            return norms
        gut = globals().get("global_unique_table")
        if gut is None or getattr(gut, "empty", True):
            return norms
        if not {"State", "Event"}.issubset(set(gut.columns)):
            return norms
        active = gut[gut["State"].astype(str).str.strip().eq("Active")]
        for ev in active["Event"].dropna().astype(str).tolist():
            ev = _base_event(ev) if "_base_event" in globals() else re.sub(r" (Begin|End)$", "", str(ev))
            ev = _ab_clean(ev)
            if ev:
                norms.add(_ab_norm(ev))
    except Exception:
        pass
    return norms


def _ab_is_process_coupled_state(state):
    s_clean = _ab_clean(state)
    s = s_clean.lower()

    # Generic labels such as Active/Operation/Running are process-coupled.
    if any(pat and pat in s for pat in ASSET_PROCESS_COUPLED_PATTERNS):
        return True

    # Data-driven labels: if the state name is also a process activity label,
    # it is already represented by the main process transition and should not
    # be duplicated as a standalone asset-behavior transition.
    return _ab_norm(s_clean) in _ab_process_event_state_norms()



def _ab_is_off_state(state):
    """True for a real off/shutdown state in the asset behavior log."""
    s = _ab_clean(state).lower()
    words = s.split()
    return s in _ASSET_OFF_STATE_WORDS or (bool(words) and words[-1] in _ASSET_OFF_STATE_WORDS)


def _ab_process_activity_states_for_asset(asset):
    """Return asset-log states already represented by process transitions for this asset.

    Example: if the process log has Asset = Granulator Eqpt and Event = Granulation,
    then a Granulation state in the asset log must not be added again as a standalone
    purple asset-behavior transition.
    """
    try:
        gut = globals().get("global_unique_table", None)
        if gut is None or getattr(gut, "empty", True):
            return set()

        target_asset = _asset_norm_name(asset) if "_asset_norm_name" in globals() else _ab_norm(asset)
        out = set()

        for _, r in gut.iterrows():
            if str(r.get("State", "")).strip() != "Active":
                continue

            row_asset = str(r.get("Asset", "")).strip()
            row_asset_norm = _asset_norm_name(row_asset) if "_asset_norm_name" in globals() else _ab_norm(row_asset)
            if row_asset_norm != target_asset:
                continue

            ev = str(r.get("Event", "")).strip()
            ev = re.sub(r" (Begin|End)$", "", ev)
            if ev:
                out.add(_ab_norm(ev))

        return out
    except Exception:
        return set()


def _ab_is_process_activity_state_for_asset(asset, state):
    """True when an asset-log state duplicates a process activity for the same asset."""
    s = _ab_norm(state)
    return bool(s) and s in _ab_process_activity_states_for_asset(asset)


def _ab_skip_available_to_off_edge(src_state, dst_state):
    """Do not add terminal Idle -> Off shutdown as a cyclic behavior edge.

    The initial Off -> Initialisation -> Idle path is kept. The resource token then
    stays in Idle for the main process and optional preparation cycles.
    """
    return _ab_is_available_state(src_state) and _ab_is_off_state(dst_state)


def _ab_is_charging_state(state):
    return "charging" in _ab_clean(state).lower()


def _ab_display_state_for_label(state):
    return "Idle" if _ab_is_available_state(state) else _ab_safe(state)


def _ab_next_t_index():
    nums = [int(v[1:]) for v in label2var.values() if isinstance(v, str) and re.fullmatch(r"t\d+", v)]
    return max(nums, default=0) + 1


def _ab_next_p_index():
    place_maps = {}
    place_maps.update(p_label2var)
    place_maps.update(pI_label2var)
    if "pA_label2var" in globals() and pA_label2var:
        place_maps.update(pA_label2var)
    nums = [int(re.sub(r"\D+", "", str(v)) or 0) for v in place_maps.values()]
    return max(nums, default=0) + 1


def _ab_resolve_core_asset_name(asset_name):
    asset_name = _ab_clean(asset_name)
    # First use the general behavior/core matching helper if possible.
    target = _asset_norm_name(asset_name)

    for core_asset in [str(a).strip() for a in global_unique_table["Asset"].drop_duplicates().tolist()] if "global_unique_table" in globals() else []:
        if _asset_norm_name(core_asset) == target:
            return core_asset

    # Then try labels in pI_label2var, including both <asset>_idle and <asset>_off.
    for place_label in pI_label2var:
        label_s = str(place_label)
        if label_s.endswith("_idle"):
            core_asset = label_s[:-5]
        else:
            direct_state = None
            for st in list(_ASSET_OFF_STATE_WORDS) + list(_ASSET_AVAILABLE_STATE_WORDS):
                suffix = "_" + re.sub(r"[^A-Za-z0-9_]+", "_", str(st)).strip("_")
                if label_s.lower().endswith(suffix.lower()):
                    core_asset = label_s[:-len(suffix)]
                    direct_state = st
                    break
            if direct_state is None:
                continue

        if _asset_norm_name(core_asset) == target:
            return core_asset

    return asset_name


def _ab_state_place_label(asset, state):
    asset = _ab_clean(asset)
    if _ab_is_available_state(state):
        return f"{asset}_idle"
    return f"{asset}_{_ab_safe(state)}"


def _ab_transition_label(asset, src_state, dst_state):
    return f"{_ab_clean(asset)}_{_ab_display_state_for_label(src_state)}_to_{_ab_display_state_for_label(dst_state)}"


def _ab_energy_family(source):
    s = _ab_clean(source)
    if not s or s in {"-", "NA", "nan", "None"}:
        return "-"
    m = re.match(r"^(.+?)([A-Z])$", s)
    if m and len(m.group(1)) >= 3:
        return m.group(1)
    m = re.match(r"^(.+?)([0-9]+)$", s)
    if m and len(m.group(1)) >= 3:
        return m.group(1)
    m = re.match(r"^(.+?)[_\-\s]+[A-Za-z0-9]+$", s)
    if m and len(m.group(1)) >= 3:
        return m.group(1)
    return s


def _ab_numeric_list(values):
    out = []
    for v in values:
        try:
            fv = float(v)
        except Exception:
            continue
        if math.isfinite(fv):
            out.append(fv)
    return out

def _ab_robust_rate_from_pairs(deltas, durations):
    """Data-driven robust rate: median of interval rates after outlier removal."""
    rates = []

    for d, t in zip(deltas, durations):
        try:
            d = float(d)
            t = float(t)
        except Exception:
            continue

        if math.isfinite(d) and math.isfinite(t) and t > 0:
            rates.append(d / t)

    if not rates:
        return None

    rates = sorted(rates)

    # small sample: use median directly
    if len(rates) < 4:
        mid = len(rates) // 2
        if len(rates) % 2 == 1:
            return float(rates[mid])
        return float((rates[mid - 1] + rates[mid]) / 2)

    med = float(pd.Series(rates).median())
    mad = float(pd.Series([abs(x - med) for x in rates]).median())

    if mad <= 1e-12:
        return med

    kept = [
        x for x in rates
        if abs(0.6745 * (x - med) / mad) <= 3.5
    ]

    if not kept:
        kept = rates

    return float(pd.Series(kept).median())

def _ab_mode_clean(values):
    vals = [str(v).strip() for v in values if str(v).strip() and str(v).strip() not in {"-", "NA", "nan", "None"}]
    return Counter(vals).most_common(1)[0][0] if vals else "-"


def _ab_state_stats(model, state):
    intervals = model.get("intervals", None)
    empty = {
        "source": "-", "family": "-", "mean_begin": None, "mean_end": None,
        "mean_delta": None, "mean_duration": None, "rate": None,
        "distribution": "-",
        "condition_source": "-", "condition_family": "-", "threshold": None,
        "target_level": None, "battery_rate": None,
    }

    if not isinstance(intervals, pd.DataFrame) or intervals.empty or "State" not in intervals.columns:
        return empty

    g = intervals.loc[intervals["State"].astype(str).str.strip().eq(_ab_clean(state))].copy()
    if g.empty:
        return empty

    durations = [x for x in _ab_numeric_list(g.get("Duration_s", pd.Series(dtype=float)).tolist()) if x > 0]
    mean_duration = sum(durations) / len(durations) if durations else None
    total_duration = sum(durations) if durations else None

    # Charging has two different meanings:
    #   - Charging Request row uses Battery and creates the immediate condition.
    #   - Charging Begin/End interval uses its own EnergyType, usually Electricity,
    #     and creates the timed transition contribution.
    if _ab_is_charging_state(state):
        # Contribution from the charging interval itself, e.g. Electricity.
        interval_source = _ab_mode_clean(g.get("EnergyType", pd.Series(dtype=str)).tolist())
        interval_family = _ab_energy_family(interval_source)

        begin_vals = _ab_numeric_list(g.get("Begin_Value", pd.Series(dtype=float)).tolist())
        end_vals = _ab_numeric_list(g.get("End_Value", pd.Series(dtype=float)).tolist())

        interval_deltas = []
        for _, rr in g.iterrows():
            try:
                bv = float(rr.get("Begin_Value"))
                ev = float(rr.get("End_Value"))
                if math.isfinite(bv) and math.isfinite(ev):
                    interval_deltas.append(ev - bv)
            except Exception:
                pass

        mean_begin = sum(begin_vals) / len(begin_vals) if begin_vals else None
        mean_end = sum(end_vals) / len(end_vals) if end_vals else None
        mean_delta = sum(interval_deltas) / len(interval_deltas) if interval_deltas else None
        total_interval_delta = sum(interval_deltas) if interval_deltas else None

        contribution_rate = _ab_robust_rate_from_pairs(interval_deltas, durations)

        # Battery condition / battery-based charge distribution.
        request_vals = _ab_numeric_list(g.get("Request_Value", pd.Series(dtype=float)).tolist())
        exit_vals = _ab_numeric_list(g.get("Exit_Value", pd.Series(dtype=float)).tolist())

        request_sources = g.get("Request_EnergyType", pd.Series(dtype=str)).tolist()
        exit_sources = g.get("Exit_EnergyType", pd.Series(dtype=str)).tolist()

        request_source = _ab_mode_clean(request_sources)
        exit_source = _ab_mode_clean(exit_sources)

        condition_source = exit_source if "battery" in str(exit_source).lower() else request_source
        condition_family = _ab_energy_family(condition_source)

        target_level = sum(exit_vals) / len(exit_vals) if exit_vals else None

        threshold = None
        if request_vals:
            threshold = math.ceil(max(request_vals) / 10.0) * 10.0

        battery_deltas = []
        battery_durations = []

        for _, rr in g.iterrows():
            try:
                rv = float(rr.get("Request_Value"))
                ev = float(rr.get("Exit_Value"))
                dur = float(rr.get("Duration_s"))

                if math.isfinite(rv) and math.isfinite(ev) and math.isfinite(dur) and dur > 0:
                    battery_deltas.append(ev - rv)
                    battery_durations.append(dur)
            except Exception:
                pass

        total_battery_delta = sum(battery_deltas) if battery_deltas else None
        battery_rate = _ab_robust_rate_from_pairs(battery_deltas, battery_durations)

        distribution = "-"
        if target_level is not None and threshold is not None and battery_rate is not None:
            distribution = f'"charge", {target_level:.6f}, {threshold:.6f}, {battery_rate:.6f}'

        return {
            "source": interval_source,
            "family": interval_family,
            "mean_begin": mean_begin,
            "mean_end": mean_end,
            "mean_delta": mean_delta,
            "mean_duration": mean_duration,
            "rate": contribution_rate,
            "distribution": distribution,
            "condition_source": condition_source,
            "condition_family": condition_family,
            "threshold": threshold,
            "target_level": target_level,
            "battery_rate": battery_rate,
        }

    source = _ab_mode_clean(g.get("EnergyType", pd.Series(dtype=str)).tolist())
    family = _ab_energy_family(source)

    begin_vals = _ab_numeric_list(
        g.get("Begin_Value", pd.Series(dtype=float)).tolist()
    )
    end_vals = _ab_numeric_list(
        g.get("End_Value", pd.Series(dtype=float)).tolist()
    )
    deltas = _ab_numeric_list(
        g.get("Delta_Value", pd.Series(dtype=float)).tolist()
    )

    mean_begin = sum(begin_vals) / len(begin_vals) if begin_vals else None
    mean_end = sum(end_vals) / len(end_vals) if end_vals else None
    mean_delta = sum(deltas) / len(deltas) if deltas else None
    total_delta = sum(deltas) if deltas else None

    # Keep Delta_Value and Duration_s paired from the SAME interval.
    # Missing energy values must not shift the remaining deltas onto
    # durations belonging to different intervals.
    paired_deltas = []
    paired_durations = []

    for _, rr in g.iterrows():
        try:
            delta = float(rr.get("Delta_Value"))
            duration = float(rr.get("Duration_s"))
        except Exception:
            continue

        if (
                math.isfinite(delta)
                and math.isfinite(duration)
                and duration > 0
        ):
            paired_deltas.append(delta)
            paired_durations.append(duration)

    rate = _ab_robust_rate_from_pairs(
        paired_deltas,
        paired_durations,
    )

    distribution = "-"
    if mean_duration is not None and mean_duration > 0:
        distribution = f'"det", {mean_duration:.6f}'

    return {
        "source": source,
        "family": family,
        "mean_begin": mean_begin,
        "mean_end": mean_end,
        "mean_delta": mean_delta,
        "mean_duration": mean_duration,
        "rate": rate,
        "distribution": distribution,
        "condition_source": "-",
        "condition_family": "-",
        "threshold": None,
        "target_level": None,
        "battery_rate": None,
    }

def _ab_state_stats_for_edge(model, src_state, dst_state):
    """
    Calculate source-state statistics using only intervals whose next
    observed state is the requested destination state.

    Example:
        Idle -> ShutDown

    Idle intervals followed by Active or by the end of the log are excluded.
    """
    intervals = model.get("intervals", None)

    if (
        not isinstance(intervals, pd.DataFrame)
        or intervals.empty
        or "State" not in intervals.columns
    ):
        return _ab_state_stats(model, src_state)

    ordered = intervals.copy()
    ordered["_Original_Index"] = ordered.index

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    sort_columns = ["Run_ID"]

    if "Start" in ordered.columns:
        ordered["Start"] = pd.to_datetime(
            ordered["Start"],
            errors="coerce",
        )
        sort_columns.append("Start")

    sort_columns.append("Interval_Order")

    ordered = ordered.sort_values(
        sort_columns,
        kind="mergesort",
    )

    source_normalized = _ab_clean(src_state)
    destination_normalized = _ab_clean(dst_state)

    selected_indices = []

    for _run_id, run_df in ordered.groupby("Run_ID", sort=False):
        run_df = run_df.reset_index(drop=True)

        for i in range(len(run_df) - 1):
            current_state = _ab_clean(run_df.loc[i, "State"])

            if current_state != source_normalized:
                continue

            # Find the next different state.
            j = i + 1

            while (
                j < len(run_df)
                and _ab_clean(run_df.loc[j, "State"]) == current_state
            ):
                j += 1

            if j >= len(run_df):
                continue

            next_state = _ab_clean(run_df.loc[j, "State"])

            if next_state == destination_normalized:
                selected_indices.append(
                    run_df.loc[i, "_Original_Index"]
                )

    filtered_model = dict(model)

    if selected_indices:
        filtered_model["intervals"] = (
            intervals.loc[selected_indices].copy()
        )
    else:
        filtered_model["intervals"] = intervals.iloc[0:0].copy()

    return _ab_state_stats(
        filtered_model,
        src_state,
    )
def _ab_internal_edges_from_behavior(model, asset=None):
    """Build standalone asset-behavior edges without touching core process flow.

    Fixes for merged INNO asset logs:
      1) group by Run_ID when it exists, so a NEW marker is a hard boundary;
      2) use stable sorting, so same-time Off/Initialisation rows keep log order;
      3) skip states already represented as process activities for the same asset
         (e.g. Granulator Eqpt + Granulation);
      4) skip only terminal available/Idle/Ready/Standby -> Off shutdown cycles;
         allow available -> Off only when Off is operational and followed by
         a later non-Off state before the process window ends.
    """
    intervals = model.get("intervals", None)
    edge_counts = Counter()

    def _skip_state(st):
        if _ab_is_process_coupled_state(st):
            return True
        if asset is not None and _ab_is_process_activity_state_for_asset(asset, st):
            return True
        return False

    def _add_edge(src, dst, cnt=1, allow_available_to_off=False):
        src = _ab_clean(src)
        dst = _ab_clean(dst)

        if not src or not dst or src == dst:
            return

        if _skip_state(src) or _skip_state(dst):
            return

        if _ab_skip_available_to_off_edge(src, dst) and not allow_available_to_off:
            return

        edge_counts[(src, dst)] += int(cnt or 1)

    if isinstance(intervals, pd.DataFrame) and not intervals.empty and "State" in intervals.columns:
        ordered = intervals.copy()

        if "Run_ID" not in ordered.columns:
            ordered["Run_ID"] = 0

        # Preserve original interval order when several intervals have the same start time.
        if "Interval_Order" not in ordered.columns:
            ordered["Interval_Order"] = range(len(ordered))

        sort_cols = ["Run_ID"]

        if "Start" in ordered.columns and ordered["Start"].notna().any():
            ordered["Start"] = pd.to_datetime(ordered["Start"], errors="coerce")
            sort_cols.append("Start")

        if "End" in ordered.columns:
            ordered["End"] = pd.to_datetime(ordered["End"], errors="coerce")

        sort_cols.append("Interval_Order")

        ordered = ordered.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)

        for _run_id, run_ordered in ordered.groupby("Run_ID", sort=False):
            run_ordered = run_ordered.reset_index(drop=True)

            # Keep row positions together with states. This is needed because the
            # terminal-shutdown rule must inspect the timestamp of the destination
            # Off interval.
            state_items = []
            for pos, state in enumerate(run_ordered["State"].tolist()):
                st = _ab_clean(state)
                if st:
                    state_items.append((pos, st))

            for item_idx, (src_pos, src) in enumerate(state_items[:-1]):
                if _skip_state(src):
                    continue

                next_item_idx = item_idx + 1

                while next_item_idx < len(state_items) and _skip_state(state_items[next_item_idx][1]):
                    next_item_idx += 1

                if next_item_idx >= len(state_items):
                    continue

                dst_pos, dst = state_items[next_item_idx]

                allow_available_to_off = False

                if _ab_is_available_state(src) and _ab_is_off_state(dst):
                    # Skip terminal shutdown, but allow real operational Off cycles.
                    if _ab_available_to_off_is_terminal_shutdown(run_ordered, dst_pos):
                        continue

                    allow_available_to_off = True

                _add_edge(src, dst, allow_available_to_off=allow_available_to_off)

    if not edge_counts:
        for e in model.get("edges", []):
            _add_edge(e.get("source", ""), e.get("target", ""), e.get("count", 1))

    return edge_counts


def _ab_initial_state_from_model(model):
    """First chronological state in an asset behavior log."""
    try:
        intervals = model.get("intervals", None)
        if isinstance(intervals, pd.DataFrame) and not intervals.empty and "State" in intervals.columns:
            ordered = intervals.copy()
            if "Start" in ordered.columns and ordered["Start"].notna().any():
                ordered = ordered.sort_values("Start", kind="mergesort")
            vals = [str(x).strip() for x in ordered["State"].dropna().tolist() if str(x).strip()]
            if vals:
                return vals[0]
    except Exception:
        pass
    try:
        vals = [str(x).strip() for x in model.get("states", []) if str(x).strip()]
        return vals[0] if vals else None
    except Exception:
        return None


def _ab_mark_initial_state_token(asset, model, place_label, place_var):
    """Put the initial asset token in the earliest observed state, not always idle."""
    initial_state = _ab_initial_state_from_model(model)
    if not initial_state:
        return

    initial_label = _ab_state_place_label(asset, initial_state)
    if place_label != initial_label:
        return

    place_tokens = globals().get("place_tokens") or globals().get("initial_marking") or {}
    globals()["place_tokens"] = place_tokens

    try:
        cap = max(1, int((globals().get("asset_parallel_capacity", {}) or {}).get(asset, 1)))
    except Exception:
        cap = 1

    # The first real state gets the token. This can be off, idle, standby, etc.
    place_tokens[place_label] = cap
    place_tokens[place_var] = cap


def _ab_add_to_global_sequence(name, label):
    seq = globals().get(name, [])
    if isinstance(seq, set):
        seq.add(label); globals()[name] = seq; return
    if isinstance(seq, tuple):
        seq = list(seq)
    if not isinstance(seq, list):
        seq = []
    if label not in seq:
        seq.append(label)
    globals()[name] = seq


def _ab_remove_from_global_sequence(name, label):
    seq = globals().get(name, [])
    if isinstance(seq, set):
        seq.discard(label); globals()[name] = seq; return
    if isinstance(seq, tuple):
        seq = list(seq)
    if isinstance(seq, list):
        globals()[name] = [x for x in seq if x != label]

def _ab_is_off_state(state):
    s = str(state).strip().lower()
    words = s.split()
    return s == "off" or (bool(words) and words[-1] == "off")

def _ab_process_run_windows():
    """
    Return one time window per cleaned process event log/run.

    Each window is:
        process_start = first timestamp in the event log
        process_end   = last timestamp in the event log

    This uses clean_run_lib, which already contains all transformed event logs
    as separate runs.
    """
    windows = []
    crl = globals().get("clean_run_lib", {}) or {}

    for run_id, d0 in crl.items():
        if d0 is None or getattr(d0, "empty", True):
            continue

        if "Time_Stamp" not in d0.columns:
            continue

        d = d0.copy()
        d["_ab_ts"] = pd.to_datetime(d["Time_Stamp"], errors="coerce")
        d = d.dropna(subset=["_ab_ts"])

        if d.empty:
            continue

        source_log = str(run_id)
        if "Source_Log" in d.columns:
            vals = [
                str(x).strip()
                for x in d["Source_Log"].dropna().astype(str).tolist()
                if str(x).strip()
            ]
            if vals:
                source_log = vals[0]

        windows.append({
            "run_id": run_id,
            "source_log": source_log,
            "start": d["_ab_ts"].min(),
            "end": d["_ab_ts"].max(),
        })

    return windows


def _ab_to_timestamp(value):
    """Robust timestamp conversion for asset-behavior timing rules."""
    try:
        return pd.to_datetime(value, errors="coerce")
    except Exception:
        return pd.NaT


def _ab_process_window_for_timestamp(ts):
    """
    Pick the process window that belongs to the timestamp.

    Priority:
      1) process window containing ts
      2) process window on the same date with smallest distance to ts
      3) globally closest process window
    """
    ts = _ab_to_timestamp(ts)

    if pd.isna(ts):
        return None

    windows = _ab_process_run_windows()

    if not windows:
        return None

    for win in windows:
        if pd.notna(win.get("start")) and pd.notna(win.get("end")):
            if win["start"] <= ts <= win["end"]:
                return win

    same_day = [
        win for win in windows
        if pd.notna(win.get("start"))
        and pd.notna(win.get("end"))
        and win["start"].date() == ts.date()
    ]

    candidates = same_day if same_day else windows

    def _distance(win):
        vals = []
        if pd.notna(win.get("start")):
            vals.append(abs((ts - win["start"]).total_seconds()))
        if pd.notna(win.get("end")):
            vals.append(abs((ts - win["end"]).total_seconds()))
        return min(vals) if vals else float("inf")

    return min(candidates, key=_distance) if candidates else None


def _ab_available_to_off_is_terminal_shutdown(run_ordered, off_pos):
    """
    Decide whether an available/idle/ready -> Off edge is only end-of-shift shutdown.

    Return True  = terminal shutdown, so do NOT add the edge.
    Return False = operational Off during the process window, so the edge can be added.

    Data-driven rule:
      - Off at or after the end of the process window is terminal shutdown;
      - Off before the process window ends is operational, even if the asset is
        not used again. This prevents idle/ready energy from accumulating after
        the raw data indicates that the equipment turned off.
    """
    if run_ordered is None or len(run_ordered) == 0:
        return True

    if off_pos is None or off_pos < 0 or off_pos >= len(run_ordered):
        return True

    row = run_ordered.iloc[int(off_pos)]

    off_start = _ab_to_timestamp(row.get("Start", pd.NaT))
    if pd.isna(off_start):
        off_start = _ab_to_timestamp(row.get("End", pd.NaT))

    if pd.isna(off_start):
        return True

    win = _ab_process_window_for_timestamp(off_start)
    if win is None or pd.isna(win.get("end")):
        return True

    process_end = win["end"]
    terminal_margin_s = float(globals().get("TERMINAL_OFF_MARGIN_S", 60.0))
    terminal_boundary = process_end - pd.to_timedelta(terminal_margin_s, unit="s")

    # Examples:
    #   Granulator Off at 16:01 while the process window ended at 15:29 -> terminal.
    #   Tablet Press Off around 15:30 while process ended at 15:29 -> terminal.
    if off_start >= terminal_boundary:
        return True

    # If Off starts before the end-window margin, it is operational Off.
    # This is true even if the asset does not turn on again in the observed day.
    return False


def _ab_off_startup_duration_samples(asset, model, dst_state):
    """
    Compute Off-startup samples from process-log start to asset Off End.

    For each process run:
        duration = Off End - process_start

    A sample is accepted only if:
        - the asset has an Off interval,
        - the next asset state is dst_state, e.g. Initialisation,
        - Off End happens inside the process event-log window.

    This automatically ignores event logs that do not have a related asset log.
    """
    intervals = model.get("intervals", None)

    if not isinstance(intervals, pd.DataFrame) or intervals.empty:
        return []

    if not {"State", "End"}.issubset(intervals.columns):
        return []

    ordered = intervals.copy()

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    if "Start" in ordered.columns:
        ordered["Start"] = pd.to_datetime(ordered["Start"], errors="coerce")

    ordered["End"] = pd.to_datetime(ordered["End"], errors="coerce")

    sort_cols = ["Run_ID"]
    if "Start" in ordered.columns and ordered["Start"].notna().any():
        sort_cols.append("Start")
    sort_cols.append("Interval_Order")

    ordered = ordered.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)

    process_windows = _ab_process_run_windows()
    samples = []

    target_dst = _ab_norm(dst_state)

    for win in process_windows:
        process_start = win["start"]
        process_end = win["end"]

        if pd.isna(process_start) or pd.isna(process_end):
            continue

        candidates = []

        for _run_id, g in ordered.groupby("Run_ID", sort=False):
            g = g.reset_index(drop=True)

            for i, row in g.iterrows():
                state = row.get("State", "")

                if not _ab_is_off_state(state):
                    continue

                off_end = row.get("End", pd.NaT)

                if pd.isna(off_end):
                    continue

                # The Off interval must be followed by the target state,
                # e.g. Off -> Initialisation.
                if i + 1 >= len(g):
                    continue

                next_state = g.loc[i + 1, "State"]

                if _ab_norm(next_state) != target_dst:
                    continue

                # Related asset-log evidence must fall inside the process-log window.
                # If not, ignore this process run for this asset.
                if off_end < process_start or off_end > process_end:
                    continue

                duration_s = (off_end - process_start).total_seconds()

                if duration_s >= 0:
                    candidates.append((off_end, duration_s))

        # If more than one candidate exists, use the earliest Off End inside the run.
        if candidates:
            candidates.sort(key=lambda x: x[0])
            samples.append(float(candidates[0][1]))

    return samples

def _ab_transition_metadata(asset, src_state, dst_state, model):
    src_available = _ab_is_available_state(src_state)
    src_charging = _ab_is_charging_state(src_state)
    dst_charging = _ab_is_charging_state(dst_state)
    dst_available = _ab_is_available_state(dst_state)

    meta = {
        "asset": asset, "source_state": src_state, "target_state": dst_state,
        "transition_type": "timed",
        "dimension": "-", "dimension_source": "-",
        "condition": "-", "condition_type": "-", "condition_value": "-",
        "impact_type": "-", "impact_value": "-",
        "distribution": "-", "weight": "-",
        "duration_mean_s": "-", "delta_mean": "-", "rate": "-"
    }

    # Rule 0: Off -> next state startup transition.
    # Duration is NOT Off Begin -> Off End.
    # Duration is process event-log start -> asset Off End.
    # This applies only to asset-behavior transitions whose source state is Off.
    src_off = _ab_is_off_state(src_state)
    dst_off = _ab_is_off_state(dst_state)

    if src_off and not dst_off:
        startup_samples = _ab_off_startup_duration_samples(
            asset=asset,
            model=model,
            dst_state=dst_state,
        )

        startup_samples = [
            float(x)
            for x in startup_samples
            if x is not None and float(x) > 0
        ]

        if startup_samples:
            mean_duration = sum(startup_samples) / len(startup_samples)

            meta["transition_type"] = "timed"
            meta["distribution"] = f'"det", {mean_duration:.6f}'
            meta["duration_mean_s"] = round(float(mean_duration), 6)
            meta["weight"] = "-"

            meta["startup_duration_source"] = "process_start_to_off_end"
            meta["startup_sample_count"] = len(startup_samples)

        else:
            # No valid process-start -> Off-End sample was found.
            # Do not invent startup time.
            default_startup = float(globals().get("OFF_STARTUP_DEFAULT_DURATION_S", 0.0))

            if default_startup > 0:
                meta["transition_type"] = "timed"
                meta["distribution"] = f'"det", {default_startup:.6f}'
                meta["duration_mean_s"] = round(default_startup, 6)
                meta["weight"] = "-"
                meta["startup_duration_source"] = "default"
                meta["startup_sample_count"] = 0
            else:
                meta["transition_type"] = "immediate"
                meta["distribution"] = "-"
                meta["weight"] = 1.0
                meta["duration_mean_s"] = 0.0
                meta["startup_duration_source"] = "no_valid_process_asset_sample"
                meta["startup_sample_count"] = 0

        return meta

    # Rule 1: transition out of available/idle.
    # Only Idle -> Charging/request is immediate.
    # Idle -> real equipment state is timed and uses the Idle-state rate.
    if src_available:

        # Idle -> Charging is an immediate conditional transition.
        if dst_charging:
            meta["transition_type"] = "immediate"
            meta["weight"] = 1.0

            st = _ab_state_stats(model, dst_state)
            meta["dimension"] = st.get("condition_family", st["family"])
            meta["dimension_source"] = st.get("condition_source", st["source"])

            if (
                    meta["dimension"] != "-"
                    and "battery" in meta["dimension"].lower()
                    and st.get("threshold") is not None
            ):
                threshold = round(float(st["threshold"]), 4)
                meta["condition_type"] = "threshold"
                meta["condition_value"] = threshold
                meta["condition"] = f'{meta["dimension_source"]} <= {threshold}'

            return meta

        # Idle -> normal asset state, e.g. Idle -> Preheat.
        # Use source Idle duration and source Idle rate.
        st = _ab_state_stats_for_edge(
            model,
            src_state,
            dst_state,
        )

        if st["mean_duration"] is not None and st["mean_duration"] > 0:
            meta["transition_type"] = "timed"
            meta["weight"] = "-"
            meta["distribution"] = st["distribution"]
            meta["duration_mean_s"] = round(float(st["mean_duration"]), 6)

            meta["dimension"] = st["family"]
            meta["dimension_source"] = st["source"]

            if st["rate"] is not None:
                meta["impact_type"] = "Rate"
                meta["impact_value"] = round(float(st["rate"]), 6)
                meta["rate"] = meta["impact_value"]

            if st["mean_delta"] is not None:
                meta["delta_mean"] = round(float(st["mean_delta"]), 6)

        else:
            meta["transition_type"] = "immediate"
            meta["weight"] = 1.0

        return meta

    # Rule 2: Charging -> available/idle is timed and has a dimension rate.
    if src_charging and dst_available:
        st = _ab_state_stats(model, src_state)
        meta["transition_type"] = "timed"
        meta["dimension"] = st["family"]
        meta["dimension_source"] = st["source"]
        if st["rate"] is not None:
            meta["impact_type"] = "rate"
            meta["impact_value"] = round(float(st["rate"]), 6)
            meta["rate"] = meta["impact_value"]
        if st["mean_duration"] is not None:
            meta["duration_mean_s"] = round(float(st["mean_duration"]), 6)
        if st["mean_delta"] is not None:
            meta["delta_mean"] = round(float(st["mean_delta"]), 6)
        if st.get("target_level") is not None:
            meta["target_level"] = round(float(st["target_level"]), 6)
        if st.get("threshold") is not None:
            meta["threshold"] = round(float(st["threshold"]), 6)
        if st.get("battery_rate") is not None:
            meta["battery_rate"] = round(float(st["battery_rate"]), 6)
        meta["distribution"] = st["distribution"]
        return meta

    # Fallback: if source state has measured duration, timed; else immediate.
    st = _ab_state_stats(model, src_state)
    if st["mean_duration"] is not None and st["mean_duration"] > 0:
        meta["transition_type"] = "timed"
        meta["dimension"] = st["family"]
        meta["dimension_source"] = st["source"]
        meta["distribution"] = st["distribution"]
        meta["duration_mean_s"] = round(float(st["mean_duration"]), 6)
        if st["rate"] is not None:
            meta["impact_type"] = "rate"
            meta["impact_value"] = round(float(st["rate"]), 6)
            meta["rate"] = meta["impact_value"]
    else:
        meta["transition_type"] = "immediate"
        meta["weight"] = 1.0
    return meta


def _get_idle_tokens_by_asset():
    """Data-driven idle capacity per asset.

    Uses current/final places_df if available. Otherwise falls back to
    asset_parallel_capacity inferred from observed parallel executions.
    No asset names are hard-coded here.
    """
    idle_tokens = {}

    if "places_df" in globals() and isinstance(places_df, pd.DataFrame):
        for _, r in places_df.iterrows():
            place_label = str(r.get("place_label", "")).strip()
            role = str(r.get("role", "")).strip().lower()
            if role == "idle" or place_label.endswith("_idle"):
                asset = place_label[:-5].strip() if place_label.endswith("_idle") else place_label.strip()
                try:
                    idle_tokens[asset] = max(1, int(float(r.get("tokens", 1))))
                except Exception:
                    idle_tokens[asset] = 1

    for asset, cap in (globals().get("asset_parallel_capacity", {}) or {}).items():
        try:
            idle_tokens.setdefault(str(asset).strip(), max(1, int(float(cap or 1))))
        except Exception:
            idle_tokens.setdefault(str(asset).strip(), 1)

    return idle_tokens


def _find_asset_model(asset):
    """Return the extracted asset-behavior model for a core asset name."""
    for raw_asset, model in (globals().get("ASSET_BEHAVIORS", {}) or {}).items():
        try:
            if _ab_resolve_core_asset_name(raw_asset) == asset:
                return model
        except Exception:
            pass
    return None


def _find_available_state(model):
    """Find the idle/available state label used in the asset log."""
    intervals = model.get("intervals", None) if isinstance(model, dict) else None
    if isinstance(intervals, pd.DataFrame) and not intervals.empty and "State" in intervals.columns:
        for state in intervals["State"].dropna().astype(str).unique():
            if _ab_is_available_state(state):
                return state
    return "Idle"


def _rate_from_intervals_for_source(model, state, source):
    """Compute a signed rate from the asset-log intervals for a specific source.

    The sign comes from the data: total(delta) / total(duration).
    If battery is being consumed while idle, the returned rate is negative.
    """
    intervals = model.get("intervals", None) if isinstance(model, dict) else None
    if not isinstance(intervals, pd.DataFrame) or intervals.empty:
        return None
    if "State" not in intervals.columns:
        return None

    g = intervals.loc[intervals["State"].astype(str).str.strip().eq(str(state).strip())].copy()
    if g.empty:
        return None

    # Prefer exact EnergyType/source match, e.g. BatteryH or BatteryL.
    if "EnergyType" in g.columns and source:
        exact = g.loc[g["EnergyType"].astype(str).str.strip().eq(str(source).strip())].copy()
        if not exact.empty:
            g = exact

    def _num(v):
        try:
            fv = float(v)
            if math.isfinite(fv):
                return fv
        except Exception:
            pass
        return None

    durations = []
    if "Duration_s" in g.columns:
        durations = [_num(v) for v in g["Duration_s"].tolist()]
        durations = [v for v in durations if v is not None and v > 0]

    deltas = []
    if "Delta_Value" in g.columns:
        deltas = [_num(v) for v in g["Delta_Value"].tolist()]
        deltas = [v for v in deltas if v is not None]

    # Fallback: derive delta from Begin_Value and End_Value.
    if not deltas and {"Begin_Value", "End_Value"}.issubset(set(g.columns)):
        for _, rr in g.iterrows():
            bv = _num(rr.get("Begin_Value"))
            ev = _num(rr.get("End_Value"))
            if bv is not None and ev is not None:
                deltas.append(ev - bv)

    rate = _ab_robust_rate_from_pairs(deltas, durations)
    return rate


def _data_driven_idle_rate_for_asset_source(asset, battery_source):
    """Signed idle/status-update battery rate from the asset log."""
    model = _find_asset_model(asset)
    if model is None:
        return None, "Idle"

    idle_state = _find_available_state(model)
    rate = _rate_from_intervals_for_source(model, idle_state, battery_source)

    # Fallback to existing state stats if exact-source filtering did not find a rate.
    if rate is None:
        try:
            st = _ab_state_stats(model, idle_state)
            rate = st.get("rate", None)
        except Exception:
            rate = None
    return rate, idle_state





# ============================================================
# Process-event-log-based Off-state integration
# ============================================================
# This block intentionally uses only:
#   - the main process event log (clean_run_lib)
#   - the asset state log intervals (ASSET_BEHAVIORS[*]["intervals"])
# It does NOT use raw/high-frequency energy files.
#
# It preserves the existing core process logic. The only structural additions are:
#   1) virtual initial Off -> available for assets whose first available state
#      starts after the beginning of the process window;
#   2) timed available -> Off sink/removal only when Off is explicitly observed
#      in the asset log.
# ============================================================

def _ab_ordered_intervals(model):
    intervals = model.get("intervals", None)
    if not isinstance(intervals, pd.DataFrame) or intervals.empty:
        return pd.DataFrame()

    ordered = intervals.copy()

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0
    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    if "Start" in ordered.columns:
        ordered["Start"] = pd.to_datetime(ordered["Start"], errors="coerce")
    if "End" in ordered.columns:
        ordered["End"] = pd.to_datetime(ordered["End"], errors="coerce")

    sort_cols = ["Run_ID"]
    if "Start" in ordered.columns and ordered["Start"].notna().any():
        sort_cols.append("Start")
    sort_cols.append("Interval_Order")

    return ordered.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)


def _ab_model_has_observed_off_state(model):
    """
    True only when the asset behavior log actually contains an Off state.

    This is intentionally based on the asset log, not raw energy data and not
    inferred from a missing final interval. It prevents adding sink/remove
    Idle_to_Off transitions for assets such as NIR when their asset log only
    contains Idle/Active.
    """
    ordered = _ab_ordered_intervals(model)
    if ordered.empty or "State" not in ordered.columns:
        return False
    for st in ordered["State"].dropna().astype(str).tolist():
        if _ab_is_off_state(st):
            return True
    return False


def _ab_first_interval(model):
    ordered = _ab_ordered_intervals(model)
    if ordered.empty:
        return None
    return ordered.iloc[0]


def _ab_first_non_marker_state_start(model):
    first = _ab_first_interval(model)
    if first is None:
        return None, pd.NaT
    return str(first.get("State", "")).strip(), _ab_to_timestamp(first.get("Start", pd.NaT))


def _ab_process_start_for_asset_first_time(first_ts):
    win = _ab_process_window_for_timestamp(first_ts)
    if win is None:
        return pd.NaT, pd.NaT
    return win.get("start", pd.NaT), win.get("end", pd.NaT)


def _ab_needs_process_triggered_initial_off(asset, model):
    """
    True when an asset's first observed non-Off state starts after the main
    process window has already started.

    This means the asset must not receive an initial token in its idle/ready
    state. Instead, the token starts in Off and the process control token
    triggers Off -> available when the process reaches that asset.
    """
    if not _asset_uses_ready_transition(asset):
        return False

    first_state, first_ts = _ab_first_non_marker_state_start(model)

    if not first_state or pd.isna(first_ts):
        return False

    # Existing explicit Off-startup models, such as Granulator, keep the old
    # planned startup logic: Off -> Initialisation timed from data.
    if _ab_is_off_state(first_state):
        return False

    process_start, process_end = _ab_process_start_for_asset_first_time(first_ts)

    if pd.isna(process_start) or pd.isna(process_end):
        return False

    margin_s = float(globals().get("PROCESS_TRIGGERED_OFF_START_MARGIN_S", 1.0))

    return first_ts > (process_start + pd.to_timedelta(margin_s, unit="s"))


def _ab_ready_control_places(asset):
    """
    Return ONLY the process-control places that feed <asset>_ready.

    This must be the place BEFORE <asset>_ready:

        previous_activity -> process_control_place -> asset_ready -> current_activity

    So we use only arcs_between.
    We do NOT use arcs_ready_buffer, arcs_idle_ready, or all_arc_lines here,
    because they may include later/current-activity arcs.
    """
    t_ready = label2var.get(f"{asset}_ready")
    if not t_ready:
        return []

    idle_label = _asset_resource_place_label(asset)
    idle_var = pI_label2var.get(idle_label)

    pA_vars = set()
    if "pA_label2var" in globals() and isinstance(pA_label2var, dict):
        pA_vars = set(pA_label2var.values())

    process_place_vars = set(p_label2var.values())

    arc_sources = []
    arc_lines = list(globals().get("arcs_between", []) or [])

    pat = re.compile(
        r"^\s*input_arc\(\s*"
        r"(p[A-Za-z0-9]*)"
        r"\s*,\s*"
        + re.escape(str(t_ready)) +
        r"\s*(?:,\s*[^)]*)?\)"
    )

    for line in arc_lines:
        m = pat.match(str(line).strip())
        if not m:
            continue

        pvar = m.group(1).strip()

        # Exclude the asset idle/resource place.
        if pvar == idle_var:
            continue

        # Exclude ready-buffer places after asset_ready.
        if pvar in pA_vars:
            continue

        # Keep only normal process-control places.
        if pvar not in process_place_vars:
            continue

        if pvar not in arc_sources:
            arc_sources.append(pvar)

    return arc_sources

def _ab_detect_no_idle_startup_pattern(asset, model):
    """
    Detect a no-idle asset sequence of the form:

        unavailable_state -> startup_state -> process_state

    Example:
        ShutDown -> Restart -> Active

    The state names are discovered from the asset log. Nothing is hard-coded.

    Returns:
        {
            "unavailable_state": ...,
            "startup_state": ...,
            "process_state": ...,
            "count": ...
        }

    Returns None for a simple two-state sequence such as:
        Off -> Active
    """
    if _asset_uses_ready_transition(asset):
        return None

    ordered = _ab_ordered_intervals(model)

    if ordered.empty or "State" not in ordered.columns:
        return None

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    sort_cols = ["Run_ID"]

    if "Start" in ordered.columns:
        ordered["Start"] = pd.to_datetime(
            ordered["Start"],
            errors="coerce",
        )
        sort_cols.append("Start")

    sort_cols.append("Interval_Order")

    ordered = ordered.sort_values(
        sort_cols,
        kind="mergesort",
    )

    candidates = Counter()

    for _run_id, run_df in ordered.groupby("Run_ID", sort=False):
        states = []

        for raw_state in run_df["State"].tolist():
            state = _ab_clean(raw_state)

            if not state:
                continue

            # Remove only consecutive repetitions.
            if not states or state != states[-1]:
                states.append(state)

        for i in range(len(states) - 2):
            unavailable_state = states[i]
            startup_state = states[i + 1]
            process_state = states[i + 2]

            unavailable_is_process = (
                _ab_is_process_coupled_state(unavailable_state)
                or _ab_is_process_activity_state_for_asset(
                    asset,
                    unavailable_state,
                )
            )

            startup_is_process = (
                _ab_is_process_coupled_state(startup_state)
                or _ab_is_process_activity_state_for_asset(
                    asset,
                    startup_state,
                )
            )

            process_is_process = (
                _ab_is_process_coupled_state(process_state)
                or _ab_is_process_activity_state_for_asset(
                    asset,
                    process_state,
                )
            )

            if unavailable_is_process:
                continue

            if startup_is_process:
                continue

            if not process_is_process:
                continue

            if len({
                _ab_norm(unavailable_state),
                _ab_norm(startup_state),
                _ab_norm(process_state),
            }) < 3:
                continue

            candidates[
                (
                    unavailable_state,
                    startup_state,
                    process_state,
                )
            ] += 1

    if not candidates:
        return None

    (
        unavailable_state,
        startup_state,
        process_state,
    ), count = candidates.most_common(1)[0]

    return {
        "unavailable_state": unavailable_state,
        "startup_state": startup_state,
        "process_state": process_state,
        "count": int(count),
    }


def _ab_direct_process_entries_for_asset(asset):
    """
    Locate process activities currently connected directly to the resource
    place of a no-idle asset.

    Existing structure:

        process_waiting_place -> process_activity
        asset_state_place    -> process_activity

    Returns one record per process activity.
    """
    resource_label = _asset_resource_place_label(asset)
    resource_var = pI_label2var.get(resource_label)

    if not resource_var:
        return []

    process_place_vars = set(p_label2var.values())
    tvar2label = {v: k for k, v in label2var.items()}

    process_tvars = []

    for source, target in _edges_from_strings(
        globals().get("arcs_idle_ready", []) or []
    ):
        if source == resource_var and str(target).startswith("t"):
            if target not in process_tvars:
                process_tvars.append(target)

    entries = []

    for process_tvar in process_tvars:
        waiting_places = []

        for source, target in _edges_from_strings(
            globals().get("arcs_between", []) or []
        ):
            if target != process_tvar:
                continue

            if source not in process_place_vars:
                continue

            if source not in waiting_places:
                waiting_places.append(source)

        if not waiting_places:
            continue

        entries.append({
            "process_transition_var": process_tvar,
            "process_transition_label": str(
                tvar2label.get(process_tvar, process_tvar)
            ),
            "waiting_places": waiting_places,
            "resource_place_var": resource_var,
            "resource_place_label": resource_label,
        })

    return entries


def _ab_add_no_idle_startup_chain(
    asset,
    model,
    next_t_box,
    next_p_box,
    seen_arcs,
):
    """
    Add demand-triggered startup behaviour for an asset with no idle state.

    Observed asset behaviour:
        ShutDown -> Restart -> Active

    Generated behaviour:
        process place + ShutDown
            -> immediate ShutDown_to_Restart
            -> Restart place
            -> timed Restart_to_Active
            -> process place

    The process activity subsequently returns the asset token to ShutDown.
    """
    global arcs_idle_ready
    global arcs_asset_behavior
    global all_arc_lines
    global arc_multiplicity
    global asset_behavior_transition_metadata
    global asset_behavior_transition_labels
    global asset_behavior_place_labels

    pattern = _ab_detect_no_idle_startup_pattern(asset, model)

    # A simple Off -> Active asset keeps the existing direct behaviour.
    if pattern is None:
        return False

    entries = _ab_direct_process_entries_for_asset(asset)

    if not entries:
        print(
            f"[no-idle startup] {asset}: startup pattern detected, "
            "but no direct process entry was found."
        )
        return False

    unavailable_state = pattern["unavailable_state"]
    startup_state = pattern["startup_state"]
    process_state = pattern["process_state"]
    observation_count = pattern["count"]

    unavailable_label = _asset_resource_place_label(asset)
    unavailable_var = pI_label2var.get(unavailable_label)

    if not unavailable_var:
        print(
            f"[no-idle startup] {asset}: resource place "
            f"{unavailable_label!r} was not found."
        )
        return False

    multiple_entries = len(entries) > 1
    added = False

    for entry in entries:
        process_tvar = entry["process_transition_var"]
        process_label = entry["process_transition_label"]
        waiting_places = entry["waiting_places"]

        # Separate startup branches prevent alternative process entries from
        # accidentally becoming one AND condition.
        branch_suffix = ""

        if multiple_entries:
            branch_suffix = (
                "__for_"
                + re.sub(
                    r"[^A-Za-z0-9_]+",
                    "_",
                    process_label,
                ).strip("_")
            )

        restart_place_label = (
            _ab_state_place_label(asset, startup_state)
            + branch_suffix
        )
        restart_place_var = _ab_register_place(
            restart_place_label,
            next_p_box,
            tokens=0,
        )

        trigger_label = (
            _ab_transition_label(
                asset,
                unavailable_state,
                startup_state,
            )
            + branch_suffix
        )

        completion_label = (
            _ab_transition_label(
                asset,
                startup_state,
                process_state,
            )
            + branch_suffix
        )

        trigger_tvar = _ab_register_transition(
            trigger_label,
            "immediate",
            next_t_box,
        )

        completion_tvar = _ab_register_transition(
            completion_label,
            "timed",
            next_t_box,
        )

        asset_behavior_place_labels[
            unavailable_label
        ] = unavailable_var

        asset_behavior_place_labels[
            restart_place_label
        ] = restart_place_var

        asset_behavior_transition_labels[
            trigger_label
        ] = trigger_tvar

        asset_behavior_transition_labels[
            completion_label
        ] = completion_tvar

        # Remove the incorrect direct resource arc:
        #
        #     ShutDown -> process activity
        #
        direct_pair = (unavailable_var, process_tvar)

        arcs_idle_ready = [
            line
            for line in arcs_idle_ready
            if direct_pair not in _edges_from_strings([line])
        ]

        arc_multiplicity.pop(direct_pair, None)

        # The immediate transition waits for both:
        #   1) process demand;
        #   2) the physical asset in the unavailable state.
        _ab_append_arc_once(
            arcs_asset_behavior,
            seen_arcs,
            f"input_arc({unavailable_var}, {trigger_tvar})",
        )
        arc_multiplicity[(unavailable_var, trigger_tvar)] = 1

        for waiting_place in waiting_places:
            _ab_append_arc_once(
                arcs_asset_behavior,
                seen_arcs,
                f"input_arc({waiting_place}, {trigger_tvar})",
            )
            arc_multiplicity[(waiting_place, trigger_tvar)] = 1

        _ab_append_arc_once(
            arcs_asset_behavior,
            seen_arcs,
            f"output_arc({trigger_tvar}, {restart_place_var})",
        )
        arc_multiplicity[(trigger_tvar, restart_place_var)] = 1

        # Timed startup/restart transition.
        _ab_append_arc_once(
            arcs_asset_behavior,
            seen_arcs,
            f"input_arc({restart_place_var}, {completion_tvar})",
        )
        arc_multiplicity[(restart_place_var, completion_tvar)] = 1

        # Return only the process-control token(s). There is no ready
        # transition and no separate ready-buffer token.
        for waiting_place in waiting_places:
            _ab_append_arc_once(
                arcs_asset_behavior,
                seen_arcs,
                f"output_arc({completion_tvar}, {waiting_place})",
            )
            arc_multiplicity[(completion_tvar, waiting_place)] = 1

        trigger_meta = _ab_transition_metadata(
            asset,
            unavailable_state,
            startup_state,
            model,
        )

        trigger_meta.update({
            "asset": asset,
            "source_state": unavailable_state,
            "target_state": startup_state,
            "transition_type": "immediate",
            "distribution": "-",
            "weight": 1.0,
            "duration_mean_s": 0.0,
            "dimension": "-",
            "dimension_source": "-",
            "impact_type": "-",
            "impact_value": "-",
            "delta_mean": "-",
            "rate": "-",
            "count": observation_count,
            "transition_var": trigger_tvar,
            "asset_level": True,
            "demand_triggered_no_idle_startup": True,
            "process_activity": process_label,
        })

        asset_behavior_transition_metadata[
            trigger_label
        ] = trigger_meta

        # The duration and multidimensional rate are extracted from the
        # observed startup-state interval, e.g. the Restart interval.
        completion_meta = _ab_transition_metadata(
            asset,
            startup_state,
            process_state,
            model,
        )

        completion_meta.update({
            "asset": asset,
            "source_state": startup_state,
            "target_state": process_state,
            "transition_type": "timed",
            "weight": "-",
            "count": observation_count,
            "transition_var": completion_tvar,
            "asset_level": True,
            "demand_triggered_no_idle_startup_completion": True,
            "process_activity": process_label,
        })

        asset_behavior_transition_metadata[
            completion_label
        ] = completion_meta

        print(
            f"[no-idle startup] {asset}: "
            f"{waiting_places} + {unavailable_label} -> "
            f"{trigger_label} -> {restart_place_label} -> "
            f"{completion_label} -> {waiting_places} -> "
            f"{process_label}"
        )

        added = True

    all_arc_lines = (
        list(globals().get("arcs_idle_ready", []) or [])
        + list(globals().get("arcs_ready_buffer", []) or [])
        + list(globals().get("arcs_active_idle", []) or [])
        + list(globals().get("arcs_between", []) or [])
        + list(globals().get("arcs_asset_behavior", []) or [])
    )

    return added
def _ab_detect_demand_triggered_restart_chain(asset, model):
    """
    Detect this pattern from the extracted asset-state sequence:

        available -> unavailable/waiting -> restart/startup -> process-coupled

    Example:
        Idle -> ShutDown -> Restart -> Active

    No asset names or state names are hard-coded.
    """
    ordered = _ab_ordered_intervals(model)

    if ordered.empty or "State" not in ordered.columns:
        return None

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    candidates = Counter()

    for _run_id, g in ordered.groupby("Run_ID", sort=False):
        states = []

        for raw_state in g["State"].tolist():
            state = _ab_clean(raw_state)

            if not state:
                continue

            # Remove consecutive duplicates only.
            if not states or state != states[-1]:
                states.append(state)

        for i in range(len(states) - 3):
            available_state = states[i]
            unavailable_state = states[i + 1]
            restart_state = states[i + 2]
            process_state = states[i + 3]

            process_coupled = (
                _ab_is_process_coupled_state(process_state)
                or _ab_is_process_activity_state_for_asset(asset, process_state)
            )

            if not _ab_is_available_state(available_state):
                continue

            if not process_coupled:
                continue

            if _ab_is_process_coupled_state(unavailable_state):
                continue

            if _ab_is_process_coupled_state(restart_state):
                continue

            if len({
                _ab_norm(available_state),
                _ab_norm(unavailable_state),
                _ab_norm(restart_state),
            }) < 3:
                continue

            candidates[
                (
                    available_state,
                    unavailable_state,
                    restart_state,
                )
            ] += 1

    if not candidates:
        return None

    return candidates.most_common(1)[0][0]


def _ab_couple_restart_to_waiting_process_token(asset, model):
    """
    Replace the autonomous unavailable -> restart behaviour with:

        waiting_process_place + unavailable_place
            -> immediate restart trigger
            -> restart place

        restart place
            -> timed restart completion
            -> idle place + waiting_process_place

    The normal waiting_process_place + idle -> asset_ready structure remains.
    """
    global arcs_asset_behavior
    global asset_behavior_transition_metadata
    global arc_multiplicity

    chain = _ab_detect_demand_triggered_restart_chain(asset, model)

    if chain is None:
        return False

    available_state, unavailable_state, restart_state = chain

    waiting_places = _ab_ready_control_places(asset)

    if not waiting_places:
        print(
            f"[demand-restart] {asset}: restart chain detected, "
            "but no process place before asset_ready was found."
        )
        return False

    # A single transition with several waiting-place inputs would incorrectly
    # create AND semantics. Do not silently construct such a net.
    if len(waiting_places) != 1:
        print(
            f"[demand-restart] {asset}: {len(waiting_places)} alternative "
            "ready-control places were found. Separate restart branches are "
            "required for this asset."
        )
        return False

    waiting_place = waiting_places[0]

    unavailable_place_label = _ab_state_place_label(
        asset,
        unavailable_state,
    )
    restart_place_label = _ab_state_place_label(
        asset,
        restart_state,
    )
    idle_place_label = _asset_resource_place_label(asset)

    unavailable_place = (
        pI_label2var.get(unavailable_place_label)
        or p_label2var.get(unavailable_place_label)
    )
    restart_place = (
        pI_label2var.get(restart_place_label)
        or p_label2var.get(restart_place_label)
    )
    idle_place = pI_label2var.get(idle_place_label)

    restart_trigger_label = _ab_transition_label(
        asset,
        unavailable_state,
        restart_state,
    )
    restart_complete_label = _ab_transition_label(
        asset,
        restart_state,
        available_state,
    )

    restart_trigger = label2var.get(restart_trigger_label)
    restart_complete = label2var.get(restart_complete_label)

    if not all([
        unavailable_place,
        restart_place,
        idle_place,
        restart_trigger,
        restart_complete,
    ]):
        print(
            f"[demand-restart] {asset}: incomplete places or transitions "
            f"for chain {chain}; coupling was not added."
        )
        return False

    seen = set(arcs_asset_behavior)

    # New order waits while the asset is shut down.
    _ab_append_arc_once(
        arcs_asset_behavior,
        seen,
        f"input_arc({waiting_place}, {restart_trigger})",
    )

    # Return the waiting order after the timed restart has completed.
    _ab_append_arc_once(
        arcs_asset_behavior,
        seen,
        f"output_arc({restart_complete}, {waiting_place})",
    )

    arc_multiplicity[(waiting_place, restart_trigger)] = 1
    arc_multiplicity[(restart_complete, waiting_place)] = 1

    # ShutDown -> Restart is a synchronization event, not a duration.
    trigger_meta = asset_behavior_transition_metadata.get(
        restart_trigger_label,
        {},
    )

    trigger_meta.update({
        "transition_type": "immediate",
        "distribution": "-",
        "weight": 1.0,
        "duration_mean_s": 0.0,
        "dimension": "-",
        "dimension_source": "-",
        "impact_type": "-",
        "impact_value": "-",
        "delta_mean": "-",
        "rate": "-",
        "demand_triggered_restart": True,
        "waiting_process_place": waiting_place,
    })

    asset_behavior_transition_metadata[
        restart_trigger_label
    ] = trigger_meta

    _ab_add_to_global_sequence(
        "immediate_transitions",
        restart_trigger_label,
    )
    _ab_remove_from_global_sequence(
        "timed_transitions",
        restart_trigger_label,
    )

    # Restart -> Idle remains timed and keeps the duration extracted from
    # the Restart interval.
    complete_meta = asset_behavior_transition_metadata.get(
        restart_complete_label,
        {},
    )
    complete_meta["demand_triggered_restart_completion"] = True
    complete_meta["waiting_process_place"] = waiting_place

    asset_behavior_transition_metadata[
        restart_complete_label
    ] = complete_meta

    print(
        f"[demand-restart] {asset}: "
        f"{waiting_place} + {unavailable_place} -> "
        f"{restart_trigger} -> {restart_place}; "
        f"{restart_complete} returns to "
        f"{idle_place} + {waiting_place}"
    )

    return True


def _ab_set_place_tokens(place_label, place_var, tokens):
    place_tokens = globals().get("place_tokens") or globals().get("initial_marking") or {}
    globals()["place_tokens"] = place_tokens
    val = int(tokens)
    place_tokens[place_label] = val
    place_tokens[place_var] = val


def _ab_force_idle_tokens(asset, tokens):
    idle_label = _asset_resource_place_label(asset)
    idle_var = pI_label2var.get(idle_label)
    if idle_var:
        _ab_set_place_tokens(idle_label, idle_var, tokens)


def _ab_register_transition(label, transition_type, next_t_box):
    if label in label2var:
        t_var = label2var[label]
    else:
        t_var = f"t{next_t_box[0]}"
        next_t_box[0] += 1
        label2var[label] = t_var
        if "lines" in globals() and isinstance(lines, list):
            lines.append(f'{t_var} = transition({json.dumps(label)})')

    if str(transition_type).lower() == "immediate":
        _ab_add_to_global_sequence("immediate_transitions", label)
        _ab_remove_from_global_sequence("timed_transitions", label)
    else:
        _ab_add_to_global_sequence("timed_transitions", label)
        _ab_remove_from_global_sequence("immediate_transitions", label)

    return t_var


def _ab_register_place(label, next_p_box, tokens=None):
    if label in pI_label2var:
        p_var = pI_label2var[label]
    elif label in p_label2var:
        p_var = p_label2var[label]
    else:
        p_var = f"p{next_p_box[0]}"
        next_p_box[0] += 1
        p_label2var[label] = p_var

    if tokens is not None:
        _ab_set_place_tokens(label, p_var, int(tokens))

    return p_var


def _ab_append_arc_once(arcs_list, seen_set, arc_str):
    if arc_str not in seen_set:
        arcs_list.append(arc_str)
        seen_set.add(arc_str)


def _ab_process_control_place_producers(control_place_var):
    """
    Return only process transitions that output to the process-control place
    BEFORE asset_ready.

    Correct meaning:

        previous_activity -> process_control_place -> asset_ready -> current_activity

    Therefore, the returned transition must be the previous activity,
    not the current activity that uses the asset.
    """
    producers = []
    arc_lines = list(globals().get("arcs_between", []) or [])

    tvar2label = {v: k for k, v in label2var.items()}

    pat = re.compile(
        r"^\s*output_arc\(\s*"
        r"(t\d+)"
        r"\s*,\s*"
        + re.escape(str(control_place_var)) +
        r"\s*(?:,\s*[^)]*)?\)"
    )

    for line in arc_lines:
        m = pat.match(str(line).strip())
        if not m:
            continue

        tvar = m.group(1).strip()
        label = str(tvar2label.get(tvar, "")).strip()

        # Safety: do not use asset-ready transitions as producers.
        if label.endswith("_ready"):
            continue

        if tvar not in producers:
            producers.append(tvar)

    return producers

def _ab_process_pre_activation_producers(control_place_var):
    """
    Given a control place before asset_ready:

        previous_activity -> control_place -> asset_ready -> asset_using_activity

    return the producer one step earlier:

        earlier_activity -> place_before_previous_activity -> previous_activity

    Example for Tablet Press:
        Compression filling -> Compression_filling_Compression -> TabletPress_ready -> Compression

    This function returns:
        Screening

    Therefore the asset on/idle token is created after Screening,
    before Compression filling starts.
    """
    arc_lines = list(globals().get("arcs_between", []) or [])
    process_place_vars = set(p_label2var.values())
    tvar2label = {v: k for k, v in label2var.items()}

    earlier_producers = []

    # First find the activity that currently produces the place before asset_ready.
    # Example: Compression filling -> Compression_filling_Compression
    current_producers = _ab_process_control_place_producers(control_place_var)

    for t_current in current_producers:
        current_label = str(tvar2label.get(t_current, "")).strip()

        if not current_label or current_label.endswith("_ready"):
            continue

        # Find process places that feed this current producer.
        # Example: Screening_Compression filling -> Compression filling
        input_places = []

        pat_in = re.compile(
            r"^\s*input_arc\(\s*"
            r"(p[A-Za-z0-9]*)"
            r"\s*,\s*"
            + re.escape(str(t_current)) +
            r"\s*(?:,\s*[^)]*)?\)"
        )

        for line in arc_lines:
            m = pat_in.match(str(line).strip())
            if not m:
                continue

            p_before = m.group(1).strip()

            if p_before not in process_place_vars:
                continue

            if p_before not in input_places:
                input_places.append(p_before)

        # Find producers of those previous places.
        # Example: Screening -> Screening_Compression filling
        for p_before in input_places:
            for t_earlier in _ab_process_control_place_producers(p_before):
                earlier_label = str(tvar2label.get(t_earlier, "")).strip()

                if not earlier_label or earlier_label.endswith("_ready"):
                    continue

                if t_earlier not in earlier_producers:
                    earlier_producers.append(t_earlier)

    return earlier_producers

def _ab_remove_active_to_idle_return_for_process_generated_asset(asset, idle_var):
    """
    If an asset idle/on token is generated by an upstream process transition,
    then the activity itself must NOT return another token to the idle place.

    Correct:
        earlier_activity -> asset_idle -> asset_ready -> current_activity

    Not correct:
        current_activity -> asset_idle

    Otherwise, every completed activity creates an extra idle token.
    """
    global arcs_active_idle, all_arc_lines, arc_multiplicity

    if not idle_var:
        return []

    event_to_assets = _active_event_to_asset_map(global_unique_table)

    asset_process_events = {
        ev
        for ev, assets in event_to_assets.items()
        if str(asset).strip() in {str(a).strip() for a in assets}
    }

    asset_tvars = {
        label2var[ev]
        for ev in asset_process_events
        if ev in label2var
    }

    if not asset_tvars:
        return []

    removed = []
    kept = []

    for line in list(globals().get("arcs_active_idle", []) or []):
        s = str(line).strip()
        remove_this = False

        for tvar in asset_tvars:
            pat = re.compile(
                r"^\s*output_arc\(\s*"
                + re.escape(str(tvar))
                + r"\s*,\s*"
                + re.escape(str(idle_var))
                + r"\s*(?:,\s*[^)]*)?\)\s*$"
            )

            if pat.match(s):
                remove_this = True
                break

        if remove_this:
            removed.append(line)
        else:
            kept.append(line)

    arcs_active_idle = kept

    for tvar in asset_tvars:
        try:
            arc_multiplicity.pop((tvar, idle_var), None)
        except Exception:
            pass

    all_arc_lines = (
        list(globals().get("arcs_idle_ready", []) or [])
        + list(globals().get("arcs_ready_buffer", []) or [])
        + list(globals().get("arcs_active_idle", []) or [])
        + list(globals().get("arcs_between", []) or [])
        + list(globals().get("arcs_asset_behavior", []) or [])
    )

    return removed
def _ab_first_non_off_state_start(model):
    """
    Return the first observed non-Off state and its start timestamp.
    """
    ordered = _ab_ordered_intervals(model)

    if ordered.empty or "State" not in ordered.columns:
        return None, pd.NaT

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    ordered = ordered.copy()
    ordered["Start"] = pd.to_datetime(ordered["Start"], errors="coerce")
    ordered = ordered.sort_values(["Run_ID", "Start", "Interval_Order"], kind="mergesort")

    for _run_id, g in ordered.groupby("Run_ID", sort=False):
        g = g.reset_index(drop=True)

        for _, row in g.iterrows():
            state = str(row.get("State", "")).strip()
            if not state:
                continue

            if not _ab_is_off_state(state):
                return state, _ab_to_timestamp(row.get("Start", pd.NaT))

    return None, pd.NaT


def _ab_initial_observed_off_duration_s(model):
    """
    Return the duration of the first observed Off interval.

    Example:
        Off Begin -> Off End / Idle Begin

    This is the startup duration before the equipment becomes available.
    """
    ordered = _ab_ordered_intervals(model)

    if ordered.empty or "State" not in ordered.columns:
        return None

    if "Run_ID" not in ordered.columns:
        ordered["Run_ID"] = 0

    if "Interval_Order" not in ordered.columns:
        ordered["Interval_Order"] = range(len(ordered))

    ordered = ordered.copy()
    ordered["Start"] = pd.to_datetime(ordered["Start"], errors="coerce")
    ordered["End"] = pd.to_datetime(ordered["End"], errors="coerce")
    ordered = ordered.sort_values(["Run_ID", "Start", "Interval_Order"], kind="mergesort")

    for _run_id, g in ordered.groupby("Run_ID", sort=False):
        g = g.reset_index(drop=True)

        if g.empty:
            continue

        first_state = str(g.loc[0, "State"]).strip()

        if not _ab_is_off_state(first_state):
            continue

        off_start = _ab_to_timestamp(g.loc[0].get("Start", pd.NaT))
        off_end = _ab_to_timestamp(g.loc[0].get("End", pd.NaT))

        if pd.isna(off_start):
            continue

        if not pd.isna(off_end):
            dur = (off_end - off_start).total_seconds()
            if dur >= 0:
                return float(dur)

        # Fallback: use the first later non-Off start.
        for j in range(1, len(g)):
            st = str(g.loc[j, "State"]).strip()

            if _ab_is_off_state(st):
                continue

            next_start = _ab_to_timestamp(g.loc[j].get("Start", pd.NaT))

            if not pd.isna(next_start):
                dur = (next_start - off_start).total_seconds()
                if dur >= 0:
                    return float(dur)

    return None


def _ab_add_process_triggered_off_to_available(asset, model, next_t_box, next_p_box, seen_arcs):
    """
    Correct initial Off/on policy.

    If the asset is initially unavailable, do NOT create an idle token from a
    process transition. Instead, preserve one asset token:

        Asset_Off --timed--> Asset_idle --ready--> Activity --back--> Asset_idle

    This keeps the normal idle/active loop and preserves idle-energy accounting.
    """
    if not _ab_needs_process_triggered_initial_off(asset, model):
        return False

    available_state = _asset_available_state(asset)
    first_state, first_ts = _ab_first_non_marker_state_start(model)
    first_non_off_state, first_non_off_ts = _ab_first_non_off_state_start(model)

    dst_state = available_state or first_non_off_state or first_state or "Idle"

    if not dst_state or _ab_is_off_state(dst_state):
        return False

    dst_label = _asset_resource_place_label(asset)
    dst_var = pI_label2var.get(dst_label)

    if not dst_var:
        dst_label = _ab_state_place_label(asset, dst_state)
        dst_var = _ab_register_place(dst_label, next_p_box, tokens=0)

    asset_behavior_place_labels[dst_label] = dst_var

    # The idle/resource place starts empty.
    # The single asset token starts in Off and moves to idle after startup.
    _ab_force_idle_tokens(asset, 0)

    off_label = _ab_state_place_label(asset, "Off")
    off_var = _ab_register_place(off_label, next_p_box, tokens=1)
    asset_behavior_place_labels[off_label] = off_var

    # Duration source:
    # A) observed Off interval if Off exists in the asset log
    # B) virtual Off duration from process start to first asset state otherwise
    duration_s = None
    duration_source = "-"

    if _ab_model_has_observed_off_state(model):
        duration_s = _ab_initial_observed_off_duration_s(model)
        duration_source = "observed_initial_off_interval"

    if duration_s is None:
        process_start, process_end = _ab_process_start_for_asset_first_time(first_ts)

        if pd.isna(process_start) or pd.isna(first_ts):
            return False

        duration_s = (first_ts - process_start).total_seconds()
        duration_source = "process_start_to_first_asset_state"

    if duration_s is None or float(duration_s) < 0:
        return False

    tr_label = _ab_transition_label(asset, "Off", dst_state)
    t_var = _ab_register_transition(tr_label, "timed", next_t_box)

    asset_behavior_transition_labels[tr_label] = t_var

    meta = _ab_transition_metadata(asset, "Off", dst_state, model)
    meta["asset"] = asset
    meta["source_state"] = "Off"
    meta["target_state"] = dst_state
    meta["transition_type"] = "timed"
    meta["dimension"] = "-"
    meta["dimension_source"] = "-"
    meta["condition"] = "-"
    meta["condition_type"] = "-"
    meta["condition_value"] = "-"
    meta["impact_type"] = "-"
    meta["impact_value"] = "-"
    meta["weight"] = "-"
    meta["distribution"] = f'"det", {float(duration_s):.6f}'
    meta["duration_mean_s"] = round(float(duration_s), 6)
    meta["startup_duration_source"] = duration_source
    meta["startup_sample_count"] = 1
    meta["count"] = 1
    meta["transition_var"] = t_var
    meta["asset_level"] = True

    asset_behavior_transition_metadata[tr_label] = meta

    _ab_append_arc_once(arcs_asset_behavior, seen_arcs, f"input_arc({off_var}, {t_var})")
    _ab_append_arc_once(arcs_asset_behavior, seen_arcs, f"output_arc({t_var}, {dst_var})")

    print(
        f"[process-off] {asset}: initial Off modeled as timed startup; "
        f"{tr_label} duration={float(duration_s):.3f}s; "
        f"idle initial tokens set to 0; no process-generated idle token added"
    )

    return True

def _ab_terminal_available_to_off_edges(model):
    """
    Do not create sink/removal Idle -> Off transitions.

    If Off is a real operational state, it should be modeled as a normal
    asset-state place:

        Idle -> Off -> Idle/Initialisation/Ready

    not as:

        Idle -> Off sink

    A sink transition removes the only asset token and requires another
    process transition to recreate it, which can generate wrong extra tokens.
    """
    return []

def _ab_off_has_later_reactivation(g, off_idx):
    """
    True if an observed Off state is followed later by another non-Off state
    in the same asset run.

    This means Idle -> Off is operational/reusable, not only final shutdown.

    Examples:
        Idle -> Off -> Idle/Active/Initialisation  = operational off, keep it
        Idle -> Off and then run ends              = terminal shutdown, skip it
    """
    if g is None or len(g) == 0:
        return False

    try:
        off_idx = int(off_idx)
    except Exception:
        return False

    if off_idx < 0 or off_idx >= len(g):
        return False

    for j in range(off_idx + 1, len(g)):
        st = str(g.loc[j, "State"]).strip()

        if not st:
            continue

        if _ab_is_off_state(st):
            continue

        # Any later non-Off state means the equipment came back into operation
        # or startup/available behavior after being Off.
        return True

    return False

def _ab_add_terminal_available_to_off(asset, model, next_t_box, next_p_box, seen_arcs):
    infos = _ab_terminal_available_to_off_edges(model)
    if not infos:
        return False

    added = False
    by_src = {}
    for info in infos:
        src = str(info.get("src_state", "")).strip()
        if not src:
            continue
        by_src.setdefault(src, []).append(info)

    for src_state, rows in by_src.items():
        src_label = _asset_resource_place_label(asset) if _ab_is_available_state(src_state) else _ab_state_place_label(asset, src_state)
        src_var = pI_label2var.get(src_label)
        if not src_var:
            src_var = _ab_register_place(src_label, next_p_box, tokens=None)

        # No explicit Off place is created for this policy.
        # The available_to_Off transition is a sink/removal transition: after
        # the timeout, the idle token is consumed and disappears. A later
        # upstream process transition can create a fresh idle token directly.
        tr_label = _ab_transition_label(asset, src_state, "Off")
        t_var = _ab_register_transition(tr_label, "timed", next_t_box)

        meta = _ab_transition_metadata(asset, src_state, "Off", model)
        meta["asset"] = asset
        meta["source_state"] = src_state
        meta["target_state"] = "Off"
        meta["transition_type"] = "timed"
        meta["weight"] = "-"

        durations = [
            float(x.get("duration_s"))
            for x in rows
            if x.get("duration_s") is not None and float(x.get("duration_s")) > 0
        ]
        if durations:
            mean_duration = sum(durations) / len(durations)
            meta["distribution"] = f'"det", {mean_duration:.6f}'
            meta["duration_mean_s"] = round(float(mean_duration), 6)
            meta["terminal_off_duration_source"] = ",".join(sorted({str(x.get("source", "")) for x in rows if x.get("source")}))

        meta["count"] = len(rows)
        meta["transition_var"] = t_var
        meta["asset_level"] = True
        asset_behavior_transition_metadata[tr_label] = meta
        asset_behavior_transition_labels[tr_label] = t_var
        asset_behavior_place_labels[src_label] = src_var

        _ab_append_arc_once(arcs_asset_behavior, seen_arcs, f"input_arc({src_var}, {t_var})")
        # No output arc here: terminal/timeout available_to_Off is a sink/removal
        # transition. A future process demand will create a fresh Off token via
        # the upstream process-transition arc added in _ab_add_process_triggered_off_to_available.
        added = True
        print(f"[process-off] {asset}: added terminal/sink {tr_label} from asset log")

    return added


def integrate_asset_behaviors_after_core():
    global arcs_asset_behavior, asset_behavior_place_labels, asset_behavior_transition_labels
    global asset_behavior_transition_metadata
    global p_label2var, label2var, lines
    global arc_multiplicity

    asset_behaviors = globals().get("ASSET_BEHAVIORS", {})
    arcs_asset_behavior = []
    asset_behavior_place_labels = {}
    asset_behavior_transition_labels = {}
    asset_behavior_transition_metadata = {}
    arc_multiplicity = globals().get("arc_multiplicity", {}) or {}

    if not asset_behaviors:
        return

    next_t = _ab_next_t_index()
    next_p = _ab_next_p_index()
    next_t_box = [next_t]
    next_p_box = [next_p]
    seen_arcs = set()

    for raw_asset, model in asset_behaviors.items():
        asset = _ab_resolve_core_asset_name(raw_asset)

        # If the equipment has no idle/standby state (for example only off/on),
        # its off state is already the resource-capacity place connected directly
        # to the process event.  Do not add standalone off_to_on/on_to_off
        # behavior transitions because they would duplicate and decouple the
        # process usage from the equipment state.
        if not _asset_uses_ready_transition(asset):
            continue

        # Add Off-state logic that is driven by the main process event log and
        # the asset-state log only. Existing process arcs remain unchanged.
        _ab_add_process_triggered_off_to_available(asset, model, next_t_box, next_p_box, seen_arcs)
        _ab_add_terminal_available_to_off(asset, model, next_t_box, next_p_box, seen_arcs)

        edge_counts = _ab_internal_edges_from_behavior(model, asset=asset)

        for (src_state, dst_state), count in edge_counts.items():
            # For process-triggered assets, available -> Off must be represented
            # only by the sink/removal transition above.  Do not also add the
            # normal internal edge available -> Off -> available, because that
            # creates the wrong loop shown in the figure.
            if _ab_needs_process_triggered_initial_off(asset, model) and (
                (_ab_is_available_state(src_state) and _ab_is_off_state(dst_state))
                or (_ab_is_off_state(src_state) and _ab_is_available_state(dst_state))
            ):
                continue

            src_place_label = _ab_state_place_label(asset, src_state)
            dst_place_label = _ab_state_place_label(asset, dst_state)

            if src_place_label in pI_label2var:
                src_place_var = pI_label2var[src_place_label]
            else:
                if src_place_label not in p_label2var:
                    p_label2var[src_place_label] = f"p{next_p_box[0]}"; next_p_box[0] += 1
                src_place_var = p_label2var[src_place_label]

            if dst_place_label in pI_label2var:
                dst_place_var = pI_label2var[dst_place_label]
            else:
                if dst_place_label not in p_label2var:
                    p_label2var[dst_place_label] = f"p{next_p_box[0]}"; next_p_box[0] += 1
                dst_place_var = p_label2var[dst_place_label]

            asset_behavior_place_labels[src_place_label] = src_place_var
            asset_behavior_place_labels[dst_place_label] = dst_place_var

            # Initial marking is data-driven: first observed state in the asset
            # log gets the initial token.  This prevents always marking *_idle.
            _ab_mark_initial_state_token(asset, model, src_place_label, src_place_var)
            _ab_mark_initial_state_token(asset, model, dst_place_label, dst_place_var)

            tr_label = _ab_transition_label(asset, src_state, dst_state)
            if tr_label not in label2var:
                t_var = f"t{next_t_box[0]}"; next_t_box[0] += 1
                label2var[tr_label] = t_var
                if "lines" in globals() and isinstance(lines, list):
                    lines.append(f'{t_var} = transition({json.dumps(tr_label)})')
            else:
                t_var = label2var[tr_label]

            asset_behavior_transition_labels[tr_label] = t_var

            meta = _ab_transition_metadata(asset, src_state, dst_state, model)
            if _ab_is_off_state(src_state):
                print(
                    "[OFF startup]",
                    _ab_transition_label(asset, src_state, dst_state),
                    "| type:", meta.get("transition_type"),
                    "| duration:", meta.get("duration_mean_s"),
                    "| samples:", meta.get("startup_sample_count"),
                    "| source:", meta.get("startup_duration_source"),
                )

            meta["count"] = int(count)
            meta["transition_var"] = t_var
            meta["asset_level"] = True
            asset_behavior_transition_metadata[tr_label] = meta

            if meta["transition_type"] == "immediate":
                _ab_add_to_global_sequence("immediate_transitions", tr_label)
                _ab_remove_from_global_sequence("timed_transitions", tr_label)
            else:
                _ab_add_to_global_sequence("timed_transitions", tr_label)
                _ab_remove_from_global_sequence("immediate_transitions", tr_label)

            # Asset-behavior transitions move one physical asset token at a time.
            # The number of available physical assets is represented by the
            # initial marking of the idle/resource place, not by arc multiplicity.
            input_mult = 1
            output_mult = 1

            input_arc_str = f"input_arc({src_place_var}, {t_var})"
            output_arc_str = f"output_arc({t_var}, {dst_place_var})"

            arc_multiplicity[(src_place_var, t_var)] = 1
            arc_multiplicity[(t_var, dst_place_var)] = 1

            for a in (input_arc_str, output_arc_str):
                if a not in seen_arcs:
                    arcs_asset_behavior.append(a)
                    seen_arcs.add(a)

    # Couple detected restart behaviour to waiting process demand.
    for raw_asset, model in asset_behaviors.items():
        asset = _ab_resolve_core_asset_name(raw_asset)

        if not _asset_uses_ready_transition(asset):
            continue

        _ab_couple_restart_to_waiting_process_token(
            asset,
            model,
        )
    print("\n# --- Integrated asset-behavior arcs (added after core refinement) ---")
    print("\n".join(arcs_asset_behavior) if arcs_asset_behavior else "(none)")

    print("\n# --- Asset-behavior transition metadata ---")
    if asset_behavior_transition_metadata:
        for k, v in asset_behavior_transition_metadata.items():
            print(f"{k}: {v}")
    else:
        print("(none)")

integrate_asset_behaviors_after_core()
def add_ready_transition_metadata():
    """
    Ready transitions are immediate in the Time dimension,
    but contribute to the Grid dimension using the Idle-state rate.
    """
    global asset_behavior_transition_metadata
    global timed_transitions, immediate_transitions

    if "asset_behavior_transition_metadata" not in globals() or asset_behavior_transition_metadata is None:
        asset_behavior_transition_metadata = {}

    for label, tvar in list(label2var.items()):
        label = str(label).strip()

        if not label.endswith("_ready"):
            continue

        asset = label[:-6].strip()
        model = _asset_behavior_model_for_asset(asset)

        if not model:
            continue

        idle_state = _asset_available_state(asset) or "Idle"
        st = _ab_state_stats(model, idle_state)

        meta = {
            "asset": asset,
            "source_state": idle_state,
            "target_state": idle_state,
            "transition_type": "immediate",
            "dimension": st["family"],
            "dimension_source": st["source"],
            "condition": "-",
            "condition_type": "-",
            "condition_value": "-",
            "impact_type": "Rate" if st["rate"] is not None else "-",
            "impact_value": round(float(st["rate"]), 6) if st["rate"] is not None else "-",
            "distribution": "-",
            "weight": 1.0,
            "duration_mean_s": round(float(st["mean_duration"]), 6) if st["mean_duration"] is not None else "-",
            "delta_mean": round(float(st["mean_delta"]), 6) if st["mean_delta"] is not None else "-",
            "rate": round(float(st["rate"]), 6) if st["rate"] is not None else "-",
            "asset_level": True,
            "transition_var": tvar,
        }

        asset_behavior_transition_metadata[label] = meta

        _ab_add_to_global_sequence("immediate_transitions", label)
        _ab_remove_from_global_sequence("timed_transitions", label)

add_ready_transition_metadata()


# ============================================================
# Batch split-release surplus-token cleanup (V12)
# ============================================================
# General rule:
#   batch_same_interval is product-token multiplicity, not physical-resource
#   multiplicity.
#
#   A surplus-resource problem occurs when:
#     1) a physical resource place is consumed by a batch transition with
#        batch_multiplicity k > 1;
#     2) the same physical resource is NOT returned by that same batch transition;
#     3) it is returned later by a normal/non-batch transition that fires once per
#        product token.
#
# Example INNO:
#     Cabinet_Off -> Dispensing liquid components     (batch k=3 consumes 1 asset)
#     Dispensing solid components -> Cabinet_Off      (normal transition fires 3 times)
#
#   Result without cleanup: the cabinet place receives 3 returned tokens although
#   only one physical cabinet exists.  We therefore add a sink cleanup only when
#   it is safe without an extra gate place:
#
#     resource place --(k-1)--> cleanup transition
#
#   The cleanup transition has NO output to the resource place.  To avoid removing
#   the valid initial asset token before the batch happens, the rule is applied
#   only when (k-1) is greater than the asset's physical capacity.  Example:
#   k=3 and capacity=1 => consume 2 surplus tokens, leaving the valid 1 token.
#
#   If the resource is consumed and returned by the same batch transition, no
#   cleanup is added because one batch firing returns only one physical asset token.
# ============================================================

BATCH_CLEANUP_VERSION = "BATCH_SPLIT_RELEASE_SURPLUS_CLEANUP_V14_NO_GATE_EXPORT_MULTIPLICITY_FIX_2026_07_03"
print(f"[batch-cleanup] version: {BATCH_CLEANUP_VERSION}")


def _bt_edges_from_strings(_lines):
    _out = []
    for _s in _lines or []:
        _m = re.findall(r"\(([^,]+),\s*([^)]+)\)", str(_s))
        if _m:
            _out.append((_m[0][0].strip(), _m[0][1].strip(), str(_s)))
    return _out


def _bt_place_label_maps():
    _place_maps = {}
    _place_maps.update(globals().get("p_label2var", {}) or {})
    _place_maps.update(globals().get("pI_label2var", {}) or {})
    if globals().get("pA_label2var", None):
        _place_maps.update(globals().get("pA_label2var") or {})
    return _place_maps, {v: k for k, v in _place_maps.items()}


def _bt_next_p_index(_p_label2var):
    _nxt = 1
    for _v in (_p_label2var or {}).values():
        _m = re.match(r"p(\d+)$", str(_v))
        if _m:
            _nxt = max(_nxt, int(_m.group(1)) + 1)
    return _nxt


def _bt_next_t_index(_label2var):
    _nums = [
        int(_v[1:])
        for _v in (_label2var or {}).values()
        if isinstance(_v, str) and re.fullmatch(r"t\d+", _v)
    ]
    return max(_nums, default=0) + 1


def _bt_clean_asset_name_from_resource_label(_place_label):
    _s = str(_place_label).strip()
    for _suffix in [
        "_idle", "_Idle", "_Off", "_off", "_Ready", "_ready",
        "_Standby", "_standby", "_Available", "_available"
    ]:
        if _s.endswith(_suffix):
            return _s[:-len(_suffix)].strip()
    return _s


def _bt_safe_label(_x):
    return re.sub(r"[^A-Za-z0-9_]+", "_", str(_x)).strip("_")


def add_batch_split_release_surplus_cleanup_transitions():
    global arcs_asset_behavior, arc_multiplicity, asset_behavior_transition_metadata
    global label2var, p_label2var, lines, immediate_transitions, timed_transitions

    _batch_map = globals().get("batch_multiplicity_map", {}) or {}
    if not _batch_map:
        print("[batch-cleanup] no batch_multiplicity_map; no cleanup needed")
        return

    if "arcs_asset_behavior" not in globals() or arcs_asset_behavior is None:
        arcs_asset_behavior = []
    if "arc_multiplicity" not in globals() or arc_multiplicity is None:
        arc_multiplicity = {}
    if "asset_behavior_transition_metadata" not in globals() or asset_behavior_transition_metadata is None:
        asset_behavior_transition_metadata = {}

    _pI_map = globals().get("pI_label2var", {}) or {}
    _resource_vars = set(_pI_map.values())
    if not _resource_vars:
        print("[batch-cleanup] no physical resource places; no cleanup needed")
        return

    _place_maps, _pvar2lbl = _bt_place_label_maps()
    _tvar2lbl = {v: k for k, v in (globals().get("label2var", {}) or {}).items()}

    _all_arc_lines = []
    for _name in [
        "arcs_idle_ready", "arcs_ready_buffer", "arcs_active_idle",
        "arcs_between", "arcs_asset_behavior"
    ]:
        _all_arc_lines.extend(globals().get(_name, []) or [])

    _edges = _bt_edges_from_strings(_all_arc_lines)

    def _mult(_u, _v):
        try:
            return max(1, int(float(arc_multiplicity.get((_u, _v), 1))))
        except Exception:
            return 1

    # Resource consumption/production, by transition.
    _resource_consumed_by_t = defaultdict(set)  # t -> {resource_place}
    _resource_produced_by_t = defaultdict(set)  # t -> {resource_place}
    _resource_producers = defaultdict(set)      # resource_place -> {t}

    # Transitions with any non-resource incident arc multiplicity > 1.
    # These are batch/product-flow transitions.  If a release transition has such
    # multiplicity, it likely fires once as a batch and does not create surplus.
    _has_non_resource_mult_gt1 = defaultdict(bool)

    for _u, _v, _s in _edges:
        _m = _mult(_u, _v)

        if _u in _resource_vars and str(_v).startswith("t"):
            _resource_consumed_by_t[_v].add(_u)
        elif str(_u).startswith("t") and _v in _resource_vars:
            _resource_produced_by_t[_u].add(_v)
            _resource_producers[_v].add(_u)
        else:
            # Non-resource arc: product/control flow.  Multiplicity here is what
            # distinguishes a batch/product-flow transition.
            if _m > 1:
                if str(_u).startswith("t"):
                    _has_non_resource_mult_gt1[_u] = True
                if str(_v).startswith("t"):
                    _has_non_resource_mult_gt1[_v] = True

    # Batch transitions and k values from data-driven detection.
    _batch_tvar_to_k = {}
    for _event, _k_raw in _batch_map.items():
        try:
            _k = int(_k_raw)
        except Exception:
            _k = 1
        if _k < 2:
            continue
        _t = label2var.get(str(_event))
        if _t:
            _batch_tvar_to_k[_t] = _k

    if not _batch_tvar_to_k:
        print("[batch-cleanup] no batch transition with k>1; no cleanup needed")
        return

    _next_p = _bt_next_p_index(globals().get("p_label2var", {}) or {})
    _next_t = _bt_next_t_index(globals().get("label2var", {}) or {})
    _seen_arcs = set(arcs_asset_behavior)
    _added = []

    for _batch_t, _k in sorted(_batch_tvar_to_k.items(), key=lambda x: x[0]):
        _batch_label = str(_tvar2lbl.get(_batch_t, _batch_t)).strip()

        # Only physical resources consumed by this batch transition are relevant.
        for _pvar in sorted(_resource_consumed_by_t.get(_batch_t, set())):

            # If the same batch transition returns the same resource, no cleanup:
            # one atomic batch firing consumes and returns one physical resource.
            if _pvar in _resource_produced_by_t.get(_batch_t, set()):
                continue

            # Find later release transitions for this resource.  If the release
            # transition itself has product multiplicity > 1, it also fires as a
            # batch and does not create surplus.  Cleanup is needed only when the
            # resource is released by normal/per-product transition(s).
            _release_ts = sorted(
                _t for _t in _resource_producers.get(_pvar, set())
                if _t != _batch_t and not _has_non_resource_mult_gt1.get(_t, False)
            )

            if not _release_ts:
                continue

            _plabel = str(_pvar2lbl.get(_pvar, _pvar)).strip()
            _safe_place = _bt_safe_label(_plabel)
            _safe_batch = _bt_safe_label(_batch_label)
            _asset = _bt_clean_asset_name_from_resource_label(_plabel)
            _release_labels = [str(_tvar2lbl.get(_t, _t)).strip() for _t in _release_ts]

            # Pure sink cleanup without an extra gate place.
            # Safety guard: do not add it when it would already be enabled at the
            # initial physical capacity. Example k=2, capacity=1 would consume the
            # valid token before the batch. For k=3, capacity=1, consume 2 tokens:
            # it is disabled at 1 token and enabled only after the surplus appears.
            try:
                _cap_map = globals().get("asset_parallel_capacity", {}) or {}
                _cap = max(1, int(_cap_map.get(_asset, 1)))
            except Exception:
                _cap = 1
            _surplus = int(_k - 1)

            if _surplus <= _cap:
                print(
                    f"[batch-cleanup] skipped no-gate cleanup for {_plabel}: "
                    f"surplus={_surplus}, capacity={_cap}. A gate would be needed "
                    f"to avoid removing the valid initial asset token."
                )
                continue

            _cleanup_label = f"{_safe_place}_{_safe_batch}_surplus_token_cleanup"
            if _cleanup_label not in label2var:
                _cleanup_t = f"t{_next_t}"
                _next_t += 1
                label2var[_cleanup_label] = _cleanup_t
                if "lines" in globals() and isinstance(lines, list):
                    lines.append(f'{_cleanup_t} = transition({json.dumps(_cleanup_label)})')
            else:
                _cleanup_t = label2var[_cleanup_label]

            _arc_resource_in = f"input_arc({_pvar}, {_cleanup_t})"

            if _arc_resource_in not in _seen_arcs:
                arcs_asset_behavior.append(_arc_resource_in)
                _seen_arcs.add(_arc_resource_in)

            # Destroy only the surplus returned by the per-product releases.
            arc_multiplicity[(_pvar, _cleanup_t)] = _surplus

            asset_behavior_transition_metadata[_cleanup_label] = {
                "asset": _asset,
                "source_state": "surplus_resource_tokens",
                "target_state": "removed",
                "transition_type": "immediate",
                "dimension": "-",
                "dimension_source": "-",
                "condition": "-",
                "condition_type": "-",
                "condition_value": "-",
                "impact_type": "-",
                "impact_value": "-",
                "distribution": "-",
                "weight": 1.0,
                "duration_mean_s": "-",
                "delta_mean": "-",
                "rate": "-",
                "asset_level": True,
                "transition_var": _cleanup_t,
                "is_batch_surplus_cleanup": True,
                "batch_event": _batch_label,
                "release_events": ", ".join(_release_labels),
                "batch_multiplicity": int(_k),
                "surplus_removed": int(_surplus),
                "cleanup_mode": "no_gate_sink",
                "physical_capacity": int(_cap),
            }

            _ab_add_to_global_sequence("immediate_transitions", _cleanup_label)
            _ab_remove_from_global_sequence("timed_transitions", _cleanup_label)
            _added.append((_batch_label, _plabel, _cleanup_label, int(_surplus), _release_labels))

    if _added:
        print("\n# --- Batch split-release surplus cleanup transitions ---")
        for _batch_label, _plabel, _cleanup_label, _surplus, _release_labels in _added:
            print(
                f"[batch-cleanup] batch={_batch_label} resource={_plabel} "
                f"release={_release_labels} surplus={_surplus} transition={_cleanup_label}"
            )
    else:
        print("[batch-cleanup] no split-release resource surplus detected")


add_batch_split_release_surplus_cleanup_transitions()

def add_battery_status_update_transitions():
    """Create one timed 1-unit battery status-update self-loop per battery source.

    Fully data-driven:
      - battery source -> asset is detected from Idle -> Charging metadata
      - multiplicity comes from the corresponding idle place token count
      - no hard-coded AGVHigh/AGVLow or BatteryH/BatteryL settings
    """
    global label2var, lines, arcs_asset_behavior, arc_multiplicity
    global asset_behavior_transition_metadata
    global timed_transitions, immediate_transitions

    if "arcs_asset_behavior" not in globals() or arcs_asset_behavior is None:
        arcs_asset_behavior = []
    if "arc_multiplicity" not in globals() or arc_multiplicity is None:
        arc_multiplicity = {}
    if "asset_behavior_transition_metadata" not in globals() or asset_behavior_transition_metadata is None:
        asset_behavior_transition_metadata = {}

    source_to_asset = {}

    for lbl, meta in asset_behavior_transition_metadata.items():
        asset = str(meta.get("asset", "")).strip()
        src_state = str(meta.get("source_state", "")).strip().lower()
        dst_state = str(meta.get("target_state", "")).strip().lower()
        ttype = str(meta.get("transition_type", "")).strip().lower()
        dim_source = str(meta.get("dimension_source", "")).strip()

        # The charging request transition carries the battery source used by this asset.
        if asset and dim_source and ttype == "immediate" and src_state.endswith("idle") and "charging" in dst_state:
            source_to_asset[dim_source] = asset

    if not source_to_asset:
        print("[INFO] No battery-source-to-asset mapping found; no status updates added.")
        return

    next_t = _ab_next_t_index()

    for battery_source, asset in sorted(source_to_asset.items()):
        if not battery_source or not asset:
            continue

        idle_place_label = f"{asset}_idle"
        p_idle = pI_label2var.get(idle_place_label)
        if not p_idle:
            print(f"[WARN] Could not find idle place for {battery_source}: {idle_place_label}")
            continue

        asset_token_arc_multiplicity = 1
        trans_label = f"{battery_source}_status_update"

        if trans_label not in label2var:
            tvar = f"t{next_t}"
            next_t += 1
            label2var[trans_label] = tvar
            lines.append(f'{tvar} = transition("{trans_label}")')
        else:
            tvar = label2var[trans_label]

        arc_in = f"input_arc({p_idle}, {tvar})"
        arc_out = f"output_arc({tvar}, {p_idle})"
        if arc_in not in arcs_asset_behavior:
            arcs_asset_behavior.append(arc_in)
        if arc_out not in arcs_asset_behavior:
            arcs_asset_behavior.append(arc_out)

        # Status update moves one idle asset token at a time.
        # Do not use idle-place marking as arc multiplicity.
        arc_multiplicity[(p_idle, tvar)] = asset_token_arc_multiplicity
        arc_multiplicity[(tvar, p_idle)] = asset_token_arc_multiplicity

        # Data-driven battery status update:
        # every 1 time unit, update the asset battery according to the observed
        # idle/available-state rate. The sign comes from the data.
        idle_rate, idle_state = _data_driven_idle_rate_for_asset_source(asset, battery_source)
        if idle_rate is None:
            print(f"[WARN] No data-driven idle battery rate found for {asset} / {battery_source}; status update has no impact.")
            impact_value = "-"
        else:
            # Keep the signed rate in the extracted table.
            # The MDPNML exporter will infer direction from the sign:
            #   negative -> decrease, positive -> increase.
            impact_value = float(idle_rate)

        asset_behavior_transition_metadata[trans_label] = {
            "asset": asset,
            "source_state": idle_state,
            "target_state": idle_state,
            "transition_type": "timed",
            "dimension": "Battery",
            "dimension_source": battery_source,
            "condition": "-",
            "condition_type": "-",
            "condition_value": "-",
            "impact_type": "Rate",
            "impact_value": impact_value,
            "distribution": '"det", 1',
            "weight": "-",
            "is_status_update": True,
            "asset_level": True,
            "transition_var": tvar,
        }

        _ab_add_to_global_sequence("timed_transitions", trans_label)
        _ab_remove_from_global_sequence("immediate_transitions", trans_label)

        print(
            f"[OK] Added {trans_label}: {p_idle} -> {tvar} -> {p_idle}, "
            f"multiplicity={asset_token_arc_multiplicity}"
        )

add_battery_status_update_transitions()

def export_false_and_to_csv(csv_prefix="FALSE_AND", out_dir="output files"):
    """
    Export places, transitions and arcs of the current FALSE-AND net to CSVs.
    Uses the same mappings as your FALSE-AND-Join drawing code.
    
    Creates in `out_dir`:
      <csv_prefix>_places.csv
      <csv_prefix>_transitions.csv
      <csv_prefix>_arcs.csv

    Places CSV has an extra 'tokens' column with the marking.
    Arcs CSV has:
      - 'multiplicity' column (default 1, or arc_multiplicity[(src,dst)] if >1)
      - 'is_inhibitor' column (True for inhibitor arcs p→t, False otherwise)
    """

    out_path = Path(out_dir)
    out_path.mkdir(exist_ok=True)

    # --- maps: transitions & places ---
    # label2var: label -> tX
    tvar2lbl = {v: k for k, v in label2var.items()}

    # places: between-events, idle, and ready-buffer places
    place_maps = dict(p_label2var)      # between-event (incl. XOR & FALSE-AND-join places)
    place_maps.update(pI_label2var)     # idle places
    if "pA_label2var" in globals() and pA_label2var:
        place_maps.update(pA_label2var) # ready buffer places

    # Safety check: no two place labels may use the same place id.
    all_place_pairs = []
    all_place_pairs += list(p_label2var.items())
    all_place_pairs += list(pI_label2var.items())

    if "pA_label2var" in globals() and pA_label2var:
        all_place_pairs += list(pA_label2var.items())

    place_id_to_labels = defaultdict(list)

    for lbl, var in all_place_pairs:
        place_id_to_labels[str(var)].append(str(lbl))

    duplicate_place_ids = {
        var: labels
        for var, labels in place_id_to_labels.items()
        if len(set(labels)) > 1
    }

    if duplicate_place_ids:
        raise RuntimeError(
            "Duplicate place IDs detected before export: "
            + str(duplicate_place_ids)
        )

    pvar2lbl = {v: k for k, v in place_maps.items()}

    # classify place roles
    idle_place_vars    = set(pI_label2var.values())
    ready_buf_vars     = set(pA_label2var.values()) if "pA_label2var" in globals() else set()
    between_place_vars = set(p_label2var.values()) - idle_place_vars - ready_buf_vars

    def place_role(p):
        lbl = pvar2lbl.get(p, p)

        if str(lbl).startswith("Buffer_to_"):
            first_event = str(lbl).replace("Buffer_to_", "", 1)

            if "_initial_buffer_tokens_for" in globals():
                return int(_initial_buffer_tokens_for(first_event))

            return 1

        if "_to_" in str(lbl) and str(lbl).endswith("_ready"):
            return "asset_ready_input"

        if p in idle_place_vars:
            return "idle"

        if p in ready_buf_vars:
            return "ready_buffer"

        if p in between_place_vars:
            return "between_events"

        return "other"

    # --- token counts for places ---
    # Priority:
    #   1) explicit place_tokens / initial_marking if user provides it
    #   2) parallel capacity inferred from max_parallel_map for the asset idle place
    #   3) fallback: 1 token for idle places, 0 elsewhere
    place_token_map = (
        globals().get("place_tokens")
        or globals().get("initial_marking")
        or {}
    )

    # ------------------------------------------------------------
    # Preserve physical resource capacity computed in model_extraction.py.
    #
    # Important:
    #   - asset_parallel_capacity may be > 1 for true parallel_timing assets.
    #   - Do not reset all assets to 1 here.
    #   - If no capacity was computed, fall back to 1 per distinct asset label.
    # ------------------------------------------------------------
    asset_parallel_capacity = globals().get("asset_parallel_capacity", {}) or {}

    if not asset_parallel_capacity:
        asset_parallel_capacity = {}

        gut = globals().get("global_unique_table", None)
        if isinstance(gut, pd.DataFrame) and "Asset" in gut.columns:
            for asset in gut["Asset"].dropna().astype(str).tolist():
                asset = asset.strip()
                if asset and asset.upper() not in {"NA", "N/A", "NAN", "NONE", "NULL", "-"}:
                    asset_parallel_capacity[asset] = 1

    _clean_capacity = {}

    for asset, cap in asset_parallel_capacity.items():
        asset = str(asset).strip()
        if not asset or asset.upper() in {"NA", "N/A", "NAN", "NONE", "NULL", "-"}:
            continue

        try:
            cap = int(float(cap))
        except Exception:
            cap = 1

        _clean_capacity[asset] = max(1, cap)

    asset_parallel_capacity = _clean_capacity
    globals()["asset_parallel_capacity"] = asset_parallel_capacity


    def num_tokens(p):
        lbl = pvar2lbl.get(p, p)

        if isinstance(place_token_map, dict) and place_token_map:
            if p in place_token_map:
                return int(place_token_map[p])
            if lbl in place_token_map:
                return int(place_token_map[lbl])

        if str(lbl).startswith("Buffer_to_"):
            return 1

        if str(lbl).endswith("_idle"):
            asset = str(lbl)[:-5]  # remove "_idle"
            return max(1, int(asset_parallel_capacity.get(asset, 1)))

        return 0

    # --- arcs as (u,v) with a 'family' column ---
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

    # collect nodes actually used (so removed/merged places won't appear)
    used_vars = set()
    for u, v in (E_idle_ready + E_ready_buf + E_active_idle + E_between + E_asset_behavior):
        used_vars.add(u)
        used_vars.add(v)

    def _sortvars(seq):
        return sorted(seq, key=lambda x: int(re.sub(r"\D+","", str(x)) or 0))

    used_tvars = [x for x in used_vars if x in tvar2lbl]
    used_pvars = [x for x in used_vars if x in pvar2lbl]

    # --- classify transitions as timed / immediate ---
    timed_labels = set(timed_transitions)

    # all immediate + all *_ready
    immediate_labels = set(immediate_transitions)

    def trans_type(lbl):
        lbl = str(lbl).strip()

        # Ready transitions are immediate in time,
        # but can still contribute to Grid through their rate.
        if lbl.endswith("_ready"):
            return "immediate"

        if lbl in immediate_labels:
            return "immediate"

        if lbl in timed_labels:
            return "timed"

        return "unknown"

    # ---------- PLACES table ----------
    places_records = []
    for p in _sortvars(used_pvars):
        places_records.append({
            "place_var":   p,
            "place_label": pvar2lbl.get(p),
            "role":        place_role(p),
            "tokens":      num_tokens(p),   # <- tokens column
        })
    places_df = pd.DataFrame(places_records)

    # ---------- TRANSITIONS table ----------
    """trans_records = []
    for t in _sortvars(used_tvars):
        lbl = tvar2lbl.get(t, t)
        trans_records.append({
            "trans_var":   t,
            "trans_label": lbl,
            "type":        trans_type(lbl),  # 'immediate' / 'timed' / 'unknown'
        })
    trans_df = pd.DataFrame(trans_records)"""
    
    # ---------- TRANSITIONS table (with parallel_observed) ----------

    parallel_map = globals().get("parallel_observed_map", {})
    parallel_timing_map = globals().get("parallel_timing_map", {})
    execution_mode_map = globals().get("execution_mode_map", {})
    batch_multiplicity_map = globals().get("batch_multiplicity_map", {})
    max_parallel = globals().get("max_parallel_map", {})

    # --- NEW: build Event -> Asset mapping from the event log summary (global_unique_table) ---
    event_to_asset = {}
    gut = globals().get("global_unique_table", None)
    if isinstance(gut, pd.DataFrame) and {"Event", "Asset"}.issubset(gut.columns):
        gut_use = gut
        # Prefer Active rows if State exists; otherwise use all
        if "State" in gut.columns:
            active = gut[gut["State"].astype(str).str.strip().str.lower().eq("active")]
            gut_use = active if not active.empty else gut

        # first-seen mapping is enough; if an event maps to multiple assets, we keep the first
        for ev, a in gut_use[["Event", "Asset"]].dropna().itertuples(index=False, name=None):
            ev = str(ev).strip()
            a = str(a).strip()
            if ev and a and ev not in event_to_asset:
                event_to_asset[ev] = a

    # Parallelism is already converted to idle-place tokens above via asset_parallel_capacity.
    # Here we keep the detailed transition-level evidence in final_transitions.csv.
    trans_records = []
    for t in _sortvars(used_tvars):
        lbl = tvar2lbl.get(t, t)

        # Look up parallel status for this transition label (keep your logic unchanged)
        lbl_str = str(lbl).strip()
        base_lbl = re.sub(r" (Begin|End)$", "", lbl_str).strip()

        # Execution-mode evidence from model_extraction.py
        mode = execution_mode_map.get(base_lbl, execution_mode_map.get(lbl_str, "sequential"))

        parallel_status = bool(
            parallel_map.get(base_lbl, parallel_map.get(lbl_str, False))
        )

        max_par = int(
            max_parallel.get(base_lbl, max_parallel.get(lbl_str, 0)) or 0
        )

        batch_k = int(
            batch_multiplicity_map.get(base_lbl, batch_multiplicity_map.get(lbl_str, 1)) or 1
        )

        if base_lbl.endswith("_ready"):
            assoc_asset = base_lbl[:-6].strip()  # remove "_ready"
        else:
            assoc_asset = event_to_asset.get(base_lbl, 0)

        if not assoc_asset:
            assoc_asset = 0

        _ab_meta = globals().get("asset_behavior_transition_metadata", {}).get(str(lbl), {})

        is_status_update = bool(_ab_meta.get("is_status_update", False))
        is_charging_lock_transition = bool(
            re.search(r"_Idle_to_.*Charging$", lbl_str)
            or re.search(r"_Charging_to_Idle$", lbl_str)
        )

        asset_level = bool(_ab_meta.get("asset_level", False) or is_status_update or is_charging_lock_transition)
        parallel_timing = (
                bool(parallel_timing_map.get(base_lbl, parallel_timing_map.get(lbl_str, False)))
                and max_par > 1
                and not asset_level
        )

        # V10 safety: exact same-interval batches are atomic batch operations,
        # not true staggered parallel timing. They move k product tokens through
        # process arcs with multiplicity k, while resource arcs remain 1.
        # Therefore never export parallel_timing=True for batch_same_interval.
        if str(mode).strip() == "batch_same_interval":
            parallel_timing = False
        trans_records.append({
            "trans_var": t,
            "trans_label": lbl,
            "type": _ab_meta.get("transition_type", trans_type(lbl)),
            "parallel_observed": parallel_status,
            "max_parallel": max_par,
            "execution_mode": mode,
            "batch_multiplicity": batch_k,
            "associated Asset": _ab_meta.get("asset", assoc_asset),
            "asset_behavior_condition": _ab_meta.get("condition", "-"),
            "asset_behavior_dimension": _ab_meta.get("dimension", "-"),
            "asset_behavior_source": _ab_meta.get("dimension_source", "-"),
            "asset_behavior_impact_type": _ab_meta.get("impact_type", "-"),
            "asset_behavior_impact_value": _ab_meta.get("impact_value", "-"),
            "parallel_timing": parallel_timing,
            "asset_level": asset_level,
        })
    trans_df = pd.DataFrame(trans_records)

    # ---------- ARCS table (with multiplicity + inhibitor) ----------

    # multiplicity dict: arc_multiplicity[(src_var, dst_var)] = k
    mult_dict = globals().get("arc_multiplicity", {}) or {}

    # ------------------------------------------------------------
    # V10 batch movement multiplicity
    # ------------------------------------------------------------
    # batch_same_interval is product-token multiplicity, not physical resource
    # capacity. Therefore multiplicity is applied only to process-control arcs
    # in E_between:
    #   process place -> batch transition / asset_ready : k
    #   batch transition -> process place               : k
    # Resource arcs remain multiplicity 1:
    #   idle/off -> transition or idle -> ready
    #   active -> idle/off
    # ------------------------------------------------------------
    batch_map_for_arcs = globals().get("batch_multiplicity_map", {}) or {}
    asset_firsts_for_batch = globals().get("asset_block_first_events", {}) or globals().get("asset_first_activation", {}) or {}

    # Normalize asset_firsts to {asset: [first_event, ...]}.
    norm_asset_firsts_for_batch = {}
    if isinstance(asset_firsts_for_batch, dict):
        for _asset, _firsts in asset_firsts_for_batch.items():
            if isinstance(_firsts, (list, tuple, set)):
                norm_asset_firsts_for_batch[str(_asset)] = [str(x) for x in _firsts]
            else:
                norm_asset_firsts_for_batch[str(_asset)] = [str(_firsts)]

    def _batch_ready_targets(_act_event):
        targets = set()
        for _asset, _firsts in norm_asset_firsts_for_batch.items():
            if str(_act_event) not in {str(x) for x in _firsts}:
                continue
            _ready_label = f"{_asset}_ready"
            _ready_var = label2var.get(_ready_label)
            if _ready_var:
                targets.add(_ready_var)
        return targets

    def _is_process_input_place_for_batch(_place_label, _act_event):
        s = str(_place_label)
        return s == f"Buffer_to_{_act_event}" or s.endswith(f"_{_act_event}")

    def _is_process_output_place_for_batch(_place_label, _act_event):
        return str(_place_label).startswith(f"{_act_event}_")

    for _act_event, _batch_k in sorted(batch_map_for_arcs.items()):
        try:
            _k = int(_batch_k)
        except Exception:
            _k = 1
        if _k < 2:
            continue

        _t_active = label2var.get(str(_act_event))
        _ready_target_vars = _batch_ready_targets(str(_act_event))
        _input_target_vars = set(_ready_target_vars)
        if not _input_target_vars and _t_active:
            _input_target_vars.add(_t_active)

        for _u, _v in E_between:
            # process place -> batch transition / ready transition
            if _v in _input_target_vars and _u in pvar2lbl:
                if _is_process_input_place_for_batch(pvar2lbl.get(_u, ""), str(_act_event)):
                    mult_dict[(_u, _v)] = max(int(mult_dict.get((_u, _v), 1)), _k)

            # batch transition -> process place
            if _t_active and _u == _t_active and _v in pvar2lbl:
                if _is_process_output_place_for_batch(pvar2lbl.get(_v, ""), str(_act_event)):
                    mult_dict[(_u, _v)] = max(int(mult_dict.get((_u, _v), 1)), _k)

    globals()["arc_multiplicity"] = mult_dict

    # inhibitor edges: same logic as in draw_petri_false_and_typed
    all_edges = E_idle_ready + E_ready_buf + E_active_idle + E_between + E_asset_behavior

    # normalize inhibitor transition labels
    raw_imm = globals().get("estimated_immediate_inhibitors", [])
    if isinstance(raw_imm, (str, bytes)):
        imm_inhib_lbls = {str(raw_imm).strip("[] '\"")}
    else:
        imm_inhib_lbls = {str(x).strip("[] '\"") for x in raw_imm}

    raw_timed = globals().get("estimated_timed_inhibitor", [])
    if not raw_timed:
        raw_timed = globals().get("estimated_timed_inhibitors", [])
    if isinstance(raw_timed, (str, bytes)):
        timed_inhib_lbls = {str(raw_timed).strip("[] '\"")}
    else:
        timed_inhib_lbls = {str(x).strip("[] '\"") for x in raw_timed}

    inhibitor_labels = imm_inhib_lbls | timed_inhib_lbls
    # Inhibitor-effect extraction is currently supported only for timed
    # transitions because the method relies on observed firing delays.
    immediate_label_set = {
        str(x).strip()
        for x in globals().get("immediate_transitions", [])
    }

    inhibitor_labels = {
        lbl
        for lbl in (imm_inhib_lbls | timed_inhib_lbls)
        if lbl not in immediate_label_set
    }
    inhibitor_tvars = {label2var[lbl] for lbl in inhibitor_labels if lbl in label2var}

    inhibitor_edges = []  # list of (place_var, trans_var) for inhibitor arcs (P -> T)
    for u, v in all_edges:
        # normal net has arcs T -> P; inhibitor arcs go P -> T from those output places
        if u in inhibitor_tvars and v in pvar2lbl:
            p = v
            t = u
            if p not in idle_place_vars:  # ignore idle places as inhibitor sources
                inhibitor_edges.append((p, t))

    def arc_rows(edges, family, is_inhibitor=False):
        rows = []
        for u, v in edges:
            if u in tvar2lbl:
                u_type, u_label = "T", tvar2lbl[u]
            else:
                u_type, u_label = "P", pvar2lbl.get(u)
            if v in tvar2lbl:
                v_type, v_label = "T", tvar2lbl[v]
            else:
                v_type, v_label = "P", pvar2lbl.get(v)

            multiplicity = int(mult_dict.get((u, v), 1))

            rows.append({
                "src_var":     u,
                "src_label":   u_label,
                "src_kind":    u_type,   # T or P
                "dst_var":     v,
                "dst_label":   v_label,
                "dst_kind":    v_type,   # T or P
                "arc_family":  family,   # idle_ready / ready_buffer / active_idle / between / inhibitor
                "multiplicity": multiplicity,
                "is_inhibitor": bool(is_inhibitor),
            })
        return rows

    arcs_records = []
    arcs_records += arc_rows(E_idle_ready,   "idle_ready",   is_inhibitor=False)
    arcs_records += arc_rows(E_ready_buf,    "ready_buffer", is_inhibitor=False)
    arcs_records += arc_rows(E_active_idle,  "active_idle",  is_inhibitor=False)
    arcs_records += arc_rows(E_between,      "between",      is_inhibitor=False)
    arcs_records += arc_rows(E_asset_behavior, "asset_behavior", is_inhibitor=False)

    # add separate rows for inhibitor arcs (P -> T)
    arcs_records += arc_rows(inhibitor_edges, "inhibitor", is_inhibitor=True)

    arcs_df = pd.DataFrame(arcs_records)
    # ------------------------------------------------------------
    # Correct asset-level multiplicities data-driven from idle tokens
    # ------------------------------------------------------------
    # Rule for asset_behavior arcs:
    #   - arc touches an idle place -> multiplicity = tokens of that idle place
    #   - otherwise -> multiplicity = 1
    # This keeps: idle(K) -> asset-state(1) and asset-state(1) -> idle(K).
    # ------------------------------------------------------------
    idle_tokens_by_asset = {}
    for _, pr in places_df.iterrows():
        place_label = str(pr.get("place_label", "")).strip()
        role = str(pr.get("role", "")).strip().lower()
        if role == "idle" or place_label.endswith("_idle"):
            asset = place_label[:-5].strip() if place_label.endswith("_idle") else place_label
            try:
                idle_tokens_by_asset[asset] = max(1, int(float(pr.get("tokens", 1))))
            except Exception:
                idle_tokens_by_asset[asset] = 1

    # Preserve explicit multiplicities for generated surplus-cleanup arcs.
    # These arcs are intentionally P -> cleanup_transition with multiplicity k-1.
    # The generic asset-behavior reset below must not overwrite them to 1,
    # otherwise the cleanup is enabled at the initial physical asset token and
    # can destroy the valid resource token before the first batch transition fires.
    cleanup_transition_labels = set()
    try:
        cleanup_transition_labels = {
            str(lbl).strip()
            for lbl, meta in (globals().get("asset_behavior_transition_metadata", {}) or {}).items()
            if bool(meta.get("is_batch_surplus_cleanup", False))
        }
    except Exception:
        cleanup_transition_labels = set()

    # ------------------------------------------------------------
    # Asset-behavior arcs must move one physical asset token at a time.
    # The number of physical resources is represented by the initial marking
    # of the idle/resource place, not by consuming/returning all tokens at once.
    # Therefore asset_behavior arcs should normally have multiplicity 1.
    # Only surplus-cleanup arcs keep their explicit multiplicity.
    # ------------------------------------------------------------
    cleanup_transition_labels = set()
    try:
        cleanup_transition_labels = {
            str(lbl).strip()
            for lbl, meta in (globals().get("asset_behavior_transition_metadata", {}) or {}).items()
            if bool(meta.get("is_batch_surplus_cleanup", False))
        }
    except Exception:
        cleanup_transition_labels = set()

    for idx, r in arcs_df.iterrows():
        if str(r.get("arc_family", "")).strip() != "asset_behavior":
            continue

        src_label = str(r.get("src_label", "")).strip()
        dst_label = str(r.get("dst_label", "")).strip()

        # Keep explicit cleanup multiplicity only.
        if src_label in cleanup_transition_labels or dst_label in cleanup_transition_labels:
            continue

        arcs_df.at[idx, "multiplicity"] = 1

    # --- write CSVs into out_dir ---
    base = out_path / csv_prefix
    places_df.to_csv(base.with_name(f"{csv_prefix}_places.csv"),     index=False)
    trans_df.to_csv(base.with_name(f"{csv_prefix}_transitions.csv"), index=False)
    arcs_df.to_csv(base.with_name(f"{csv_prefix}_arcs.csv"),         index=False)

    return places_df, trans_df, arcs_df

# regenerate final CSVs
places_df, trans_df, arcs_df = export_false_and_to_csv("final", out_dir="output files")
places_df.head(), trans_df.head(), arcs_df.head()
def draw_petri_false_and_typed(out_base="FALSE-AND-Join_typed", rankdir="LR", dpi=110):
    """
    Same structure as your previous draw_petri_false_and, but:
      - immediate transitions: black bars
      - timed transitions: white bars
    Classification:
      - label in immediate_transitions or label endswith('_ready') => immediate
      - else if label in timed_transitions => timed

    Additionally:
      - if arc_multiplicity[(u, v)] > 1, show that number as a label on the arc.
      - for inhibitor transitions (estimated_immediate_inhibitors / estimated_timed_inhibitor[s]),
        draw inhibitor arcs from their *output* places back to the transition, except
        when the output place is an idle place.
      - draw tokens in places as black circle(s) based on the 'tokens' column in places_df.
    """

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

    # ---------- classify transitions (DO NOT USE inhibitor sets here) ----------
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
    # expect: arc_multiplicity[(src_var, dst_var)] = k (int)
    # if it doesn't exist, just behave as if all multiplicities = 1
    mult_dict = globals().get("arc_multiplicity", {})

    # ---------- inhibitor transitions ----------
    # estimated_immediate_inhibitors / estimated_timed_inhibitor(s) may be
    # a single string OR a list; normalize both to sets of labels.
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

    # map inhibitor labels -> transition vars (tX)
    inhibitor_tvars = {label2var[lbl] for lbl in inhibitor_labels if lbl in label2var}

    # find output places of inhibitor transitions from existing arcs
    inhibitor_edges = []   # list of (place_var, trans_var) for inhibitor arcs
    for u, v in all_edges:
        # normal net has arcs T -> P, we invert them for inhibitor arcs
        if u in inhibitor_tvars and v in pvar2lbl:
            p = v
            t = u
            # ignore idle places as inhibitor sources
            if p not in idle_place_vars:
                inhibitor_edges.append((p, t))

    # ---------- token counts for places (from places_df.tokens if available) ----------
    place_token_map = {}

    if "places_df" in globals():
        df = globals()["places_df"]
        if hasattr(df, "columns") and "place_var" in df.columns and "tokens" in df.columns:
            # map place_var -> tokens
            place_token_map = {str(v): int(t) for v, t in zip(df["place_var"], df["tokens"])}

    def _num_tokens(p):
        if place_token_map:
            return place_token_map.get(str(p), 0)
        # fallback: no tokens_df; keep everything unmarked (or you can keep old idle=1 rule)
        lbl = pvar2lbl.get(p, p)
        return 1 if str(lbl).endswith("_idle") else 0

    # ---------- Graph ----------
    g = Digraph("PN_FALSE_AND_TYPED", engine="dot")
    g.attr(rankdir=rankdir, splines="true", dpi=str(dpi),
           overlap="false", concentrate="false", pack="true", packmode="graph",
           nodesep="0.35", ranksep="0.8")
    g.attr("node", fontname="Helvetica", penwidth="1.0")
    g.attr("edge", fontname="Helvetica")

    # ---- Transitions: bars colored by type ----
    for t in _sortvars(used_tvars):
        lbl = tvar2lbl.get(t, t)
        if is_immediate(lbl):
            fill = "black"
        elif is_timed(lbl):
            fill = "white"
        else:
            fill = "#efefef"   # fallback for unclassified
        g.node(
            t,
            label="",          # empty inside
            xlabel=lbl,        # human label outside
            shape="box",
            style="filled",
            fillcolor=fill,
            fixedsize="true",
            width="0.25",
            height="0.8"
        )

    # ---- Places: circles, now with token markings ----
    for p in _sortvars(used_pvars):
        lbl = pvar2lbl.get(p, p)
        n_tok = _num_tokens(p)
        n_tok = int(n_tok) if n_tok else 0
        if n_tok <= 0:
            token_label = ""
        elif n_tok <= 3:
            token_label = "●" * n_tok
        else:
            token_label = str(n_tok)

        g.node(
            p,
            label=token_label,   # black circles as text inside the place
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
                # label shown along the arc (i.e., "on top")
                g.edge(u, v, label=str(mult))
            else:
                g.edge(u, v)

    _add_edges(E_idle_ready,  "#1f77b4")  # idle → ready
    _add_edges(E_ready_buf,   "#2ca02c")  # ready → buffer / active
    _add_edges(E_active_idle, "#ff7f0e")  # active → idle
    _add_edges(E_between,     "black")    # between events (incl. XOR & FALSE-AND-joins)
    _add_edges(E_asset_behavior, "#9467bd")  # integrated asset behavior

    # ---- Inhibitor arcs (extra overlay, do NOT replace normal arcs) ----
    # Draw them with a circle on the transition side, above normal arcs.
    if inhibitor_edges:
        g.attr('edge', color="black")
        for p, t in inhibitor_edges:
            g.edge(
                p, t,
                arrowhead="odot",   # circle instead of arrowhead
                arrowsize="0.7",
                constraint="false", # don't affect layout
                headport="n"        # connect at top of transition so it's above the normal arc
            )

    # ---- render ----
    try:

        png_path = g.render(out_base, format="png", cleanup=True)
        print(f"Saved PNG: {png_path}")
    except CalledProcessError:
        print("PNG render failed; saving SVG fallback.")
        svg_path = g.render(out_base, format="svg", cleanup=True)
        print(f"Saved SVG: {svg_path}")


# actually draw it
Path("figs").mkdir(exist_ok=True)
draw_petri_false_and_typed(out_base=str(Path("figs") / "05-Final PN"))
