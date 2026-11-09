"""A minimal hello-world DAG to verify the Airflow stack is working."""

from __future__ import annotations

import pendulum

from airflow.sdk import DAG, task


with DAG(
    dag_id="hello_world",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
) as dag:

    @task
    def say_hello() -> str:
        print("Hello, world!")
        return "Hello, world!"

    @task
    def say_goodbye(greeting: str) -> None:
        print(f"Got greeting: {greeting!r}. Goodbye!")

    say_goodbye(say_hello())
