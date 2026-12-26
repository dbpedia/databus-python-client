"""Tests for StepContext runtime reference resolution."""

import re

import pytest

from databusclient.workflow.context import StepContext, StepReferenceError
from databusclient.workflow.engine import WorkflowEngine, WorkflowExecutionError


def test_resolve_exact_reference_preserves_type():
    ctx = StepContext()
    ctx.set_output("fetch", "output_files", ["/tmp/a.ttl", "/tmp/b.ttl"])

    assert ctx.resolve("${steps.fetch.output_files}") == ["/tmp/a.ttl", "/tmp/b.ttl"]


def test_resolve_embedded_and_nested_references():
    ctx = StepContext()
    ctx.set_output("fetch", "version_id", "2026.01")
    ctx.set_output("fetch", "output_files", ["/tmp/a.ttl"])

    resolved = ctx.resolve(
        {
            "tag": "release-${steps.fetch.version_id}",
            "files": "${steps.fetch.output_files}",
            "items": ["v=${steps.fetch.version_id}", 42, None],
        }
    )

    assert resolved == {
        "tag": "release-2026.01",
        "files": ["/tmp/a.ttl"],
        "items": ["v=2026.01", 42, None],
    }


def test_resolve_unknown_step_or_key_raises():
    ctx = StepContext()
    ctx.set_output("fetch", "output_files", ["/tmp/a.ttl"])

    with pytest.raises(StepReferenceError, match="unknown or not-yet-executed"):
        ctx.resolve("${steps.missing.output_files}")

    with pytest.raises(StepReferenceError, match="no recorded output"):
        ctx.resolve("${steps.fetch.nonexistent}")


@pytest.mark.parametrize(
    "expr",
    [
        "${steps.fetch}",
        "${steps.fetch.}",
        "${steps..output_files}",
        "${steps..}",
        "${steps.}",
        "prefix-${steps.fetch}-suffix",
        "${steps.fetch.output_files}-${steps.fetch}",
    ],
)
def test_resolve_malformed_step_reference_raises(expr):
    ctx = StepContext()
    ctx.set_output("fetch", "output_files", ["/tmp/a.ttl"])

    with pytest.raises(StepReferenceError, match=re.escape("Malformed step reference")):
        ctx.resolve(expr)


def test_resolve_malformed_step_reference_in_nested_structures():
    ctx = StepContext()
    ctx.set_output("fetch", "output_files", ["/tmp/a.ttl"])

    with pytest.raises(StepReferenceError, match=re.escape("Malformed step reference")):
        ctx.resolve(["/tmp/ok.ttl", "${steps.fetch}"])

    with pytest.raises(StepReferenceError, match=re.escape("Malformed step reference")):
        ctx.resolve({"files": "${steps.fetch.}"})


def test_malformed_step_reference_surfaces_as_workflow_execution_error(monkeypatch):
    class ResolveStep:
        def run(self, step_config, context):
            context.resolve(step_config)

    from databusclient.workflow import steps as steps_module

    monkeypatch.setitem(steps_module.STEP_REGISTRY, "deploy", ResolveStep)

    engine = WorkflowEngine()
    with pytest.raises(WorkflowExecutionError, match=re.escape("Malformed step reference")):
        engine.run([{"name": "publish", "command": "deploy", "files": "${steps.fetch}"}])
