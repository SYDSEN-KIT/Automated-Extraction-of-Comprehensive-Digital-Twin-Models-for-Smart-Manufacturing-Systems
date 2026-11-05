import os
os.environ.setdefault("MPLBACKEND", "Agg")

import sys
from pathlib import Path

_root = Path(__file__).resolve().parent
sys.path.insert(0, str(_root / "components"))
sys.path.insert(0, str(_root))
_globals = globals()

sections = [
    _root / "components" / "asset_behavior_extraction.py",
    _root / "components" / "model_extraction.py",
    _root / "components" / "control_flow_construction.py",
    _root / "components" / "multidimensional.py",
    _root / "components" / "time_at_risk_dimension.py",
    _root / "components" / "mdpnml_generation.py",
]


for _path in sections:
    FINAL_EVENTS = ["MAG1 Completed", "MAG2 Completed"]
    FIRST_EVENTS = ["NewOrder"]
    BUFFER_TO_FIRST_EVENT = [""]
    exec(_path.read_text(encoding="utf-8"), _globals, _globals)
