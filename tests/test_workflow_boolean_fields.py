from unittest import mock

import pytest

from databusclient.workflow.context import StepContext
from databusclient.workflow.steps import DeleteStep, DownloadStep, StepValidationError


@pytest.mark.parametrize("value, expected", [("false", False), ("True", True), (False, False), (None, False)])
@pytest.mark.parametrize("field", ["all_versions", "validate_checksum"])
def test_download_boolean_fields(tmp_path, field, value, expected):
    config = {"name": "get", "uri": "https://example.org/a", "localdir": str(tmp_path), field: value}
    with mock.patch("databusclient.workflow.steps.api_download") as download:
        DownloadStep().run(config, StepContext())
    assert download.call_args.kwargs[field] is expected


@pytest.mark.parametrize("value, expected", [("false", False), ("true", True)])
def test_delete_dry_run_text(value, expected):
    config = {"name": "rm", "uris": "https://example.org/a", "api_key": "k", "dry_run": value}
    with mock.patch("databusclient.workflow.steps.api_delete") as delete:
        DeleteStep().run(config, StepContext())
    assert delete.call_args.kwargs["dry_run"] is expected


@pytest.mark.parametrize("value", ["", "maybe"])
def test_delete_rejects_unclear_dry_run(value):
    config = {"name": "rm", "uris": "https://example.org/a", "api_key": "k", "dry_run": value}
    with mock.patch("databusclient.workflow.steps.api_delete") as delete:
        with pytest.raises(StepValidationError, match="must be true or false"):
            DeleteStep().run(config, StepContext())
    delete.assert_not_called()
