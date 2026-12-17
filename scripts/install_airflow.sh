#!/bin/bash
# Installs Airflow 2.10.5 in its own virtual environment (.venv-airflow), separate from the
# project's .venv so their libraries never clash. Run once, from the project folder.
set -euo pipefail
AIRFLOW_VERSION=2.10.5
PYTHON_VERSION=3.12
python3.12 -m venv .venv-airflow
.venv-airflow/bin/pip install --upgrade pip
.venv-airflow/bin/pip install "apache-airflow==${AIRFLOW_VERSION}" pyyaml \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
.venv-airflow/bin/airflow version
