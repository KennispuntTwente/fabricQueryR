import pytest
from fabricqueryr_sandbox.integration_matrix import select_groups


def test_default_selection_keeps_all_the_integration_groups():
    matrices = select_groups("all", "")
    assert len(matrices["core"]["include"]) == 10
    assert len(matrices["preview"]["include"]) == 2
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


@pytest.mark.parametrize("groups", ["unknown", "sql,", "preview-livy"])
def test_invalid_or_mismatched_selection_fails(groups):
    with pytest.raises(ValueError, match="Unknown test groups for lane core"):
        select_groups("core", groups)
