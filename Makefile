# Zeitgeist automation - CI-only (GitHub Actions ubuntu runner).
#
# On Windows/PowerShell run the `zeitgeist` console script directly
# (see README.md); `make` is not required there.

SHELL := /bin/bash
VENV ?= .venv
BIN := $(VENV)/bin
ZEITGEIST := $(BIN)/zeitgeist

.PHONY: install lint typecheck ingest quality dbt test dashboard lambda-package clean

install:
	python3 -m venv $(VENV)
	$(BIN)/pip install -e ".[dev]"

lint:
	$(BIN)/ruff check src functions

typecheck:
	$(BIN)/mypy

ingest:
	$(ZEITGEIST) ingest

quality:
	$(ZEITGEIST) quality

dbt:
	$(ZEITGEIST) dbt

test:
	$(ZEITGEIST) test

dashboard:
	$(BIN)/streamlit run dashboard/app.py

# Deployment package for terraform/core's Lambda functions: the zeitgeist
# package plus functions/ handlers, flattened into one zip.
lambda-package:
	rm -rf build/lambda && mkdir -p build/lambda
	$(BIN)/pip install --target build/lambda .
	cp -r functions build/lambda/
	cd build/lambda && zip -qr ../zeitgeist-ingest.zip .

clean:
	rm -rf build/lambda dbt/target dbt/logs
