from pathlib import Path
import argparse

parser = argparse.ArgumentParser()
parser.add_argument('--cmakedir', action='store_true', required=True)
parser.parse_args()
from . import _paralix
print(Path(_paralix.__file__).resolve().parent / 'cmake')
