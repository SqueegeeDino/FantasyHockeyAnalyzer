import sys
from pathlib import Path
import json


_PROJECT_ROOT = Path(__file__).resolve().parents[1]


def debug_print(*values, sep=" ", end="\n", file=None, flush=False):
    """Print values with the caller's file, line number, and function name."""
    caller = sys._getframe(1)
    filename = caller.f_code.co_filename
    if not filename.startswith("<"):
        path = Path(filename).resolve()
        try:
            path = path.relative_to(_PROJECT_ROOT)
        except ValueError:
            pass
        filename = path.as_posix()

    prefix = f"[{filename}:{caller.f_lineno} {caller.f_code.co_name}]"
    print(prefix, *values, sep=sep, end=end, file=file, flush=flush)

def dump(result, export_name):
        with open(f"{export_name}_output.json", "w", encoding="utf-8") as file:
            json.dump(result, file, indent=4, ensure_ascii=False)
