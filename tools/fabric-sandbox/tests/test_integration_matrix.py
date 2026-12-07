import pytest
from fabricqueryr_sandbox.integration_matrix import select_groups


def test_default_selection_keeps_all_the_integration_groups():
    matrices = select_groups("all", "")
    assert len(matrices["core"]["include"]) == 14
    assert len(matrices["preview"]["include"]) == 4
    assert select_groups("preview", "")["core"] == {"include": []}


def test_focused_selection_sets_drivers_and_skips_unselected_provisioning():
    matrices = select_groups("all", "sql, discovery")
    assert matrices["preview"] == {"include": []}
    discovery, sql = matrices["core"]["include"]
    assert discovery["filter"] == "integration-fabric-auth-discovery"
    assert sql["odbc"] and sql["adbc"] and not sql["spark"]
    matrices = select_groups("all", "preview-livy")
    assert matrices["core"] == {"include": []}
    assert matrices["preview"]["include"][0]["spark"]


@pytest.mark.parametrize("group, suffix", [
    ("onelake-writes", ""),
    ("onelake-writes-no-schemas", "-no-schemas"),
])
def test_exact_writes_can_run_alone_with_the_locked_delta_runtime(group, suffix):
    matrices = select_groups("preview", group)
    write_test, = matrices["preview"]["include"]
    assert write_test["filter"] == f"integration-fabric-onelake-write-types{suffix}$"
    assert write_test["delta"] and write_test["spark"]


def test_spark_job_definition_can_run_alone_with_the_locked_delta_runtime():
    matrices = select_groups("core", "spark-job-definition")
    spark_job, = matrices["core"]["include"]
    assert spark_job["filter"] == "integration-fabric-jobs-spark-definition$"
    assert spark_job["delta"] and spark_job["spark"]
    assert matrices["preview"] == {"include": []}


@pytest.mark.parametrize("group", ["livy-hc", "livy-hc-query"])
def test_high_concurrency_livy_groups_select_separate_tests(group):
    matrices = select_groups("core", group)
    test, = matrices["core"]["include"]
    assert test["filter"] == f"integration-fabric-{group}$"
    assert test["spark"]


@pytest.mark.parametrize("groups", ["unknown", "sql,", "preview-livy"])
def test_invalid_or_mismatched_selection_fails(groups):
    with pytest.raises(ValueError, match="Unknown test groups for lane core"):
        select_groups("core", groups)
