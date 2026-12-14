import os
import importlib.util
from pathlib import Path
import yaml


def contracts_dir() -> Path:
    """Finds contracts/: env var -> sibling clone of the main repo -> parent (when integrated)."""
    here = Path(__file__).resolve()
    candidates = []
    if os.getenv("MAWSIM_CONTRACTS_DIR"):
        candidates.append(Path(os.environ["MAWSIM_CONTRACTS_DIR"]))
    for parent in here.parents:
        candidates += [parent / "contracts", parent / "ps-agroclimate-alerts" / "contracts"]
    for c in candidates:
        if (c / "schemas.py").exists():
            return c
    raise FileNotFoundError(
        "contracts/ not found: clone ps-agroclimate-alerts next to your repo or set MAWSIM_CONTRACTS_DIR"
    )


def load_contracts():
    d = contracts_dir()
    spec = importlib.util.spec_from_file_location("mawsim_contracts", d / "schemas.py")
    schemas = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(schemas)
    thresholds = yaml.safe_load((d / "thresholds.yaml").read_text(encoding="utf-8"))
    return schemas, thresholds