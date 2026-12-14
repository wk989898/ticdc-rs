#!/usr/bin/env python3
"""Native two-table EXCHANGE over partitioned Pulsar topics."""
import os,runpy
from pathlib import Path
os.environ['EXCHANGE_BROKER_KIND']='pulsar'
runpy.run_path(str(Path(__file__).with_name('exchange-mq-test.py')),run_name='__main__')
