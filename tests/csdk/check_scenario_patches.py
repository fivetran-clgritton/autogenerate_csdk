"""Apply each scenario patch (scenarios 7 and 12) to the repo's connector modules, with no database needed, and check
that every patch target is found exactly once and that the patched modules have no undefined names (needs pyflakes).

Usage: python tests/csdk/check_scenario_patches.py h2 cubrid exasol mimer
"""
import importlib.util, os, sys, types, subprocess, tempfile
from unittest import mock
R = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for m in ("jpype", "duckdb", "pyexasol", "mimerpy", "jpype.types"):
    sys.modules.setdefault(m, mock.MagicMock())
for db in sys.argv[1:]:
    path = f"{R}/{db}/scenarios.py"
    spec = importlib.util.spec_from_file_location(f"scn_{db}", path)
    mod = importlib.util.module_from_spec(spec)
    sys.argv_backup, sys.argv = sys.argv, [path]
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.argv = sys.argv_backup
    factories = {"crash_after_checkpoints": (5,), **{n: (("/tmp/hook.json", 1000) if n == "writes_during_read" else ("/tmp/hook.json",)) for n in dir(mod) if n.startswith("writes_")}}
    for name, args in factories.items():
        files = {n: open(f"{R}/{db}/{n}").read() for n in sorted(os.listdir(f"{R}/{db}")) if n.endswith(".py") and n != "scenarios.py"}
        try:
            getattr(mod, name)(*args)(files)
        except AssertionError as e:
            print(f"{db} {name}: PATCH FAILED: {e}"); continue
        with tempfile.TemporaryDirectory() as d:
            for n, t in files.items():
                open(f"{d}/{n}", "w").write(t)
            r = subprocess.run([sys.executable, "-m", "pyflakes", d], capture_output=True, text=True)
            out = (r.stdout + r.stderr).replace(d + "/", "")
            bad = [l for l in out.splitlines() if "undefined name" in l or "SyntaxError" in l or "No module named pyflakes" in l]
            print(f"{db} {name}: patch applied; " + ("; ".join(bad) if bad else "no undefined names"))
