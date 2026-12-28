from datetime import datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable


def alert_on_failure(context):
    ti = context["ti"]
    print(
        f"ALERT: DAG {ti.dag_id}, task {ti.task_id} failed, data interval "
        f"{context.get('data_interval_start')} - {context.get('data_interval_end')}"
    )


@task
def extract(data_interval_start=None, data_interval_end=None):
    import io
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = PostgresHook(postgres_conn_id="bikes_db")
    df = hook.get_df(
        "SELECT * FROM rentals WHERE ts >= %(start)s AND ts < %(end)s",
        parameters={
            "start": data_interval_start.naive(),
            "end": data_interval_end.naive(),
        },
    )

    df = df.drop_duplicates()

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    key = f"staging/rentals/month={data_interval_start:%Y-%m}/data.parquet"
    S3Hook(aws_conn_id="aws_default").load_file_obj(
        buffer, key=key, bucket_name="datalake", replace=True
    )

    return key


@task(retries=0)
def validate(key: str, data_interval_start=None, data_interval_end=None):
    import io
    import pandas as pd
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    obj = S3Hook(aws_conn_id="aws_default").get_key(key, bucket_name="datalake")
    df = pd.read_parquet(io.BytesIO(obj.get()["Body"].read()))

    start = data_interval_start.naive()
    end = data_interval_end.naive()

    checks = {
        "no rows": df.empty,
        "missing values": df.isnull().any().any(),
        "duplicated timestamps": df["ts"].duplicated().any(),
        "timestamps outside interval": ((df["ts"] < start) | (df["ts"] >= end)).any(),
        "negative rentals": (df["rentals"] < 0).any(),
        "casual + registered != rentals": (
            df["casual"] + df["registered"] != df["rentals"]
        ).any(),
    }
    failed = [name for name, is_bad in checks.items() if is_bad]

    if failed:
        raise ValueError(f"Validation failed for {key}: {', '.join(failed)}")
    return key


@task
def publish(source_bucket_key: str):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    dest_bucket_key = source_bucket_key.replace("staging/", "raw/", 1)
    S3Hook(aws_conn_id="aws_default").copy_object(
        source_bucket_key,
        dest_bucket_key,
        source_bucket_name="datalake",
        dest_bucket_name="datalake",
    )


@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2011, 1, 1),
    end_date=datetime(2013, 1, 1),
    catchup=False,
    max_active_runs=4,
    tags=["bikes"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": 2.0,
        "execution_timeout": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
)
def bike_ingest():
    publish(validate(extract()))


bike_ingest()
