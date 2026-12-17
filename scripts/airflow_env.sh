# Load with:  source scripts/airflow_env.sh   (from the project folder, in every new Terminal)
# Airflow settings for running it locally on a Mac, next to the project.
PROJECT_DIR="$(pwd)"
export MIGRATOR_PROJECT_DIR="$PROJECT_DIR"
export AIRFLOW_HOME="$PROJECT_DIR/airflow_home"        # Airflow's own database, logs, config
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"  # where it looks for DAG files
export AIRFLOW__CORE__LOAD_EXAMPLES=False              # hide the ~50 example DAGs
export AIRFLOW__WEBSERVER__WEB_SERVER_PORT=8080
# `airflow standalone` starts its scheduler, web server and triggerer by running the command
# `airflow` again, so that command must be on the PATH. Added at the END of PATH, so the
# project's own python (from .venv) still comes first if that environment is active.
case ":$PATH:" in *":$PROJECT_DIR/.venv-airflow/bin:"*) ;; *) export PATH="$PATH:$PROJECT_DIR/.venv-airflow/bin" ;; esac
# macOS fixes: stop proxy look-ups and fork-safety crashes in Airflow's worker processes
export no_proxy="*"
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
echo "Airflow home: $AIRFLOW_HOME"
command -v airflow >/dev/null && echo "airflow command: $(command -v airflow)" || echo "airflow not found: run bash scripts/install_airflow.sh first"
