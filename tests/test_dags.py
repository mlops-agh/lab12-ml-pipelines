import pytest
from airflow.dag_processing.dagbag import DagBag


@pytest.fixture(scope="module")
def dag_bag():
    return DagBag(dag_folder="dags")


@pytest.fixture(scope="module")
def tasks(dag_bag):
    return [
        task
        for dag_id in ("bike_ingest", "bike_training")
        for task in dag_bag.dags[dag_id].tasks
    ]


def test_dags_import_without_errors(dag_bag):
    assert dag_bag.import_errors == {}
    assert "bike_ingest" in dag_bag.dags
    assert "bike_training" in dag_bag.dags


def test_tasks_have_retries(tasks):
    for task in tasks:
        if task.task_id != "validate":
            assert task.retries >= 1, task.task_id


def test_tasks_have_timeout_and_failure_callback(tasks):
    for task in tasks:
        assert task.execution_timeout is not None, task.task_id
        assert task.on_failure_callback, task.task_id


def test_training_runs_one_at_a_time(dag_bag):
    assert dag_bag.dags["bike_training"].max_active_runs == 1
