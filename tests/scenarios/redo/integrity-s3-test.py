#!/usr/bin/env python3
"""Run the source-integrity publication/recovery cases against real S3."""
import os,runpy
from pathlib import Path
os.environ['INTEGRITY_STORAGE_KIND']='s3'
runpy.run_path(str(Path(__file__).with_name('integrity-redo-test.py')),run_name='__main__')
