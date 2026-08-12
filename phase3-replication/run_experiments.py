# Backwards-compatible entry point. All real logic lives in measure.py.
#
#   python3 run_experiments.py        ->  python3 measure.py --full
#   python3 run_experiments.py --quick ->  python3 measure.py --quick

import os
import subprocess
import sys

if __name__ == "__main__":
    base = os.path.dirname(os.path.abspath(__file__))
    measure = os.path.join(base, "measure.py")
    args = sys.argv[1:]
    if not args:
        args = ["--full"]
    subprocess.check_call([sys.executable, measure] + args)
