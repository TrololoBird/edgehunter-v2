"""Stable statistical boundary for deployed trading rules."""
import ast
import hashlib
import json
from pathlib import Path


def rule_fingerprint(parameters: dict) -> str:
    root = Path(__file__).resolve().parents[1]
    paths = [*root.glob("strategies/*.py"), *root.glob("engine/detectors/*.py")]
    paths.extend(root / name for name in (
        "engine/analyzer.py", "engine/course_structure.py", "engine/levels.py",
        "engine/microstructure.py", "engine/market_diagnostics.py", "engine/volume_profile.py", "engine/coin_state.py",
        "storage/repos/signals.py", "execution/bingx_vst_executor.py",
        "core/types.py", "execution/outcome_diagnostics.py", "execution/signal_book.py", "core/math_utils.py", "app.py",
    ))
    digest = hashlib.sha256(json.dumps(parameters, sort_keys=True).encode())
    for path in sorted(paths):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if path.name == "app.py":
            methods = [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                       and any(token in node.name for token in
                               ("course", "minute", "phase", "pump", "macro_rebound", "signal", "zone", "analy", "strateg", "data_pipeline", "market_dump"))]
            tree.body = list(methods)  # type: ignore[assignment]
        # Comments, formatting and documentation do not change trading decisions.
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                if ast.get_docstring(node, clean=False) is not None:
                    node.body.pop(0)
        digest.update(str(path.relative_to(root)).encode())
        digest.update(ast.dump(tree, include_attributes=False).encode())
    return digest.hexdigest()
