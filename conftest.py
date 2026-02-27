import os
import sys

# Ensure the project root (where s3_analyzer.py and s3_duplicate_finder.py live)
# is on sys.path so tests can import them as top-level modules.
ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

