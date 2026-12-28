from datetime import datetime, timedelta

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

ML_ENV = {
    "requirements": ["mlflow==3.18.0", "polars==2.2.0", "scikit-learn==1.9.1"],
    "system_site_packages": False,
    "expect_airflow": False,
    "venv_cache_path": "/opt/airflow/venv-cache",
}


def alert_on_failure(context):
    ti = context["ti"]
    print(
        f"ALERT: DAG {ti.dag_id}, task {ti.task_id} failed, data interval "
        f"{context.get('data_interval_start')} - {context.get('data_interval_end')}"
    )


@task.virtualenv(**ML_ENV)
def build_datasets(test_start: str, test_end: str) -> dict:
    from bike_demand.data import build_datasets

    return build_datasets(test_start, test_end)


@task.virtualenv(**ML_ENV)
def train(model_name: str, datasets: dict, month: str) -> dict:
    from bike_demand.training import train_model

    return train_model(
        model_name,
        datasets["train"],
        datasets["test"],
        run_name=f"{month}-{model_name}",
    )


@task
def select_best(results: list[dict]) -> dict:
    best = min(results, key=lambda result: result["test_mae"])
    print(f"Best model: {best['model_name']}, test MAE {best['test_mae']:.2f}")
    return best


@task.virtualenv(**ML_ENV)
def evaluate_champion(datasets: dict) -> float | None:
    from bike_demand.registry import evaluate_champion

    return evaluate_champion(datasets["test"])


@task.short_circuit
def is_better_than_champion(best: dict, champion_mae: float | None) -> bool:
    return champion_mae is None or best["test_mae"] < champion_mae


@task.virtualenv(**ML_ENV)
def promote(best: dict) -> int:
    from bike_demand.registry import promote

    return promote(best["model_uri"])


@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2011, 4, 1),
    end_date=datetime(2013, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["bikes"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": 2.0,
        "execution_timeout": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
)
def bike_training():
    wait_for_data = S3KeySensor(
        task_id="wait_for_data",
        bucket_name="datalake",
        bucket_key="raw/rentals/month={{ data_interval_start.strftime('%Y-%m') }}/data.parquet",
        aws_conn_id="aws_default",
        deferrable=True,
        poke_interval=30,
        timeout=60 * 60,
    )

    datasets = build_datasets(
        test_start="{{ data_interval_start | ds }}",
        test_end="{{ data_interval_end | ds }}",
    )
    results = train.partial(
        datasets=datasets,
        month="{{ data_interval_start.strftime('%Y-%m') }}",
    ).expand(model_name=["ridge", "random_forest", "gradient_boosting"])

    wait_for_data >> datasets

    best = select_best(results)
    champion_mae = evaluate_champion(datasets)
    is_better_than_champion(best, champion_mae) >> promote(best)


bike_training()
