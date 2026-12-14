#!/usr/bin/env python3
"""Run two-table EXCHANGE recovery after losing all local S3 caches."""
import os,runpy
from pathlib import Path
os.environ['EXCHANGE_STORAGE_KIND']='s3'
runpy.run_path(str(Path(__file__).with_name('exchange-redo-test.py')),run_name='__main__')
