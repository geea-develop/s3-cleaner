import os
import sys

# Ensure the src directory is on sys.path so tests can import modules.
SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)
