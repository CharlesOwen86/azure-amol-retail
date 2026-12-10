PYTHON ?= python

.PHONY: help install test lint fmt run ingest spark scan

help:
	@echo "install  pip install requirements-dev.txt"
	@echo "test     pytest (pandas/pyarrow, no Azure)"
	@echo "lint     ruff check"
	@echo "fmt      ruff format"
	@echo "ingest   copy sample CSVs into local bronze (ADF Copy stand-in)"
	@echo "run      ingest + silver parquet (no Spark, no Azure)"
	@echo "spark    pyspark job on local bronze (needs PySpark + Java 8/11/17)"
	@echo "scan     fail if secrets appear in the tree"

install:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements-dev.txt

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .

fmt:
	$(PYTHON) -m ruff format .

ingest:
	$(PYTHON) -m spark.ingest

run:
	$(PYTHON) -m spark.local_run

spark:
	$(PYTHON) -m spark.job --master local[*]

scan:
	$(PYTHON) -m spark.scan
