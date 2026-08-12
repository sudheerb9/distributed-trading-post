"""
Backward-compatible entry point. All logic lives in measure.py.

  python3 run_experiments.py          →  python3 measure.py --report
"""

import os
import subprocess
import sys

if __name__ == "__main__":
    base = os.path.dirname(os.path.abspath(__file__))
    measure = os.path.join(base, "measure.py")
    if len(sys.argv) == 1:
        subprocess.check_call([sys.executable, measure, "--report"])
    else:
        subprocess.check_call([sys.executable, measure] + sys.argv[1:])
