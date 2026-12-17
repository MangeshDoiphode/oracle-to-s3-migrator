"""Loads the real DAG file with Airflow, if Airflow is installed in this environment."""
import pytest

pytest.importorskip("airflow")


def test_dag_loads_with_expected_tasks(monkeypatch, tmp_path):
    from pathlib import Path

    from airflow.models import DagBag

    root = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("MIGRATOR_PROJECT_DIR", str(root))
    bag = DagBag(dag_folder=str(root / "dags"), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.get_dag("oracle_to_s3_migration")
    assert [t.task_id for t in dag.topological_sort()] == ["check_source", "migrate", "validate", "summary"]
    assert dag.get_task("migrate").retries == 2
    assert dag.get_task("summary").trigger_rule == "all_done"
    assert dag.max_active_runs == 1
