"""DAG integrity tests. Run inside the Airflow image with:  astro dev pytest"""

import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def dag_bag():
    return DagBag(include_examples=False)


def test_no_import_errors(dag_bag):
    assert dag_bag.import_errors == {}, f"DAG import errors: {dag_bag.import_errors}"


def test_pipeline_structure(dag_bag):
    dag = dag_bag.get_dag("cfpb_complaints_pipeline")
    assert dag is not None
    expected = ["create_tables", "extract_load_cfpb", "dbt_seed", "dbt_run", "dbt_test", "verify_snowflake"]
    assert sorted(dag.task_ids) == sorted(expected)
    # tasks must run strictly in this order
    for upstream, downstream in zip(expected, expected[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_dags_have_tags_and_retries(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.tags, f"{dag_id} has no tags"
        for task in dag.tasks:
            assert task.retries >= 1, f"{dag_id}.{task.task_id} has no retries"
