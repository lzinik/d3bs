"""`$`-ref resolution: context walks, security rule, nested structures."""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.workflow.refs import WorkflowRefError, resolve_ref, resolve_structure


def _ctx() -> dict[str, Any]:
    return {
        "trigger": {"mr_id": "42", "repo": {"host": "github.com"}},
        "nodes": {
            "check": {"status": "ok", "outputs": {"ci_status": "failed", "n": 3}, "error": None},
            "nap": {"status": "pending", "outputs": {}, "error": None},
        },
        "run": {"id": "r-1", "workflow": "ci_babysitter", "started_at": "2026-08-24T00:00:00Z"},
    }


def test_trigger_and_nested_walk() -> None:
    assert resolve_ref("$trigger.mr_id", _ctx()) == "42"
    assert resolve_ref("$trigger.repo.host", _ctx()) == "github.com"


def test_nodes_walk() -> None:
    assert resolve_ref("$nodes.check.status", _ctx()) == "ok"
    assert resolve_ref("$nodes.check.outputs.ci_status", _ctx()) == "failed"
    assert resolve_ref("$nodes.nap.outputs", _ctx()) == {}


def test_run_walk() -> None:
    assert resolve_ref("$run.id", _ctx()) == "r-1"
    assert resolve_ref("$run.workflow", _ctx()) == "ci_babysitter"


def test_non_dollar_strings_pass_through() -> None:
    assert resolve_ref("plain literal", _ctx()) == "plain literal"
    assert resolve_ref("", _ctx()) == ""


def test_underscore_parts_rejected_security() -> None:
    with pytest.raises(WorkflowRefError):
        resolve_ref("$trigger.__class__", _ctx())
    with pytest.raises(WorkflowRefError):
        resolve_ref("$nodes.check._private", _ctx())


def test_unresolvable_path_raises_friendly_error() -> None:
    with pytest.raises(WorkflowRefError, match="ghost"):
        resolve_ref("$nodes.check.outputs.ghost", _ctx())


def test_resolve_structure_nested() -> None:
    value = {
        "mr": "$trigger.mr_id",
        "detail": {"status": "$nodes.check.outputs.ci_status", "keep": 7},
        "items": ["$run.id", "literal", {"deep": "$nodes.check.outputs.n"}],
    }
    out = resolve_structure(value, _ctx())
    assert out == {
        "mr": "42",
        "detail": {"status": "failed", "keep": 7},
        "items": ["r-1", "literal", {"deep": 3}],
    }


def test_resolve_structure_keys_never_resolved() -> None:
    out = resolve_structure({"$trigger.mr_id": "value"}, _ctx())
    assert out == {"$trigger.mr_id": "value"}


def test_resolve_structure_scalars_untouched() -> None:
    assert resolve_structure(5, _ctx()) == 5
    assert resolve_structure(None, _ctx()) is None
    assert resolve_structure(True, _ctx()) is True


# ---------------------------------------------------------------------------
#  Embedded interpolation
# ---------------------------------------------------------------------------


def test_embedded_prefix_midfix_and_multiple_tokens() -> None:
    assert resolve_structure("d3bs/$trigger.mr_id", _ctx()) == "d3bs/42"
    assert (
        resolve_structure("$trigger.mr_id: automated fix", _ctx())
        == "42: automated fix"
    )
    assert (
        resolve_structure(
            "run $run.id saw $nodes.check.outputs.ci_status", _ctx()
        )
        == "run r-1 saw failed"
    )


def test_embedded_non_string_scalar_stringifies() -> None:
    assert resolve_structure("count=$nodes.check.outputs.n!", _ctx()) == "count=3!"


def test_dollar_dollar_escapes_literal() -> None:
    assert resolve_structure("cost $$100", _ctx()) == "cost $100"
    assert resolve_structure("$$trigger.mr_id", _ctx()) == "$trigger.mr_id"


def test_embedded_token_ends_at_punctuation_and_hyphen() -> None:
    # `-x` is outside the token charset: the ref is `$trigger.mr_id`
    assert resolve_structure("d3bs/$trigger.mr_id-x", _ctx()) == "d3bs/42-x"
    assert resolve_structure("see $nodes.check.status.", _ctx()) == "see ok."


def test_embedded_dict_valued_token_rejected() -> None:
    with pytest.raises(WorkflowRefError, match="scalar"):
        resolve_structure("payload: $nodes.check.outputs", _ctx())


def test_embedded_unknown_key_raises() -> None:
    with pytest.raises(WorkflowRefError, match="ghost"):
        resolve_structure("v=$nodes.check.outputs.ghost", _ctx())


def test_dollar_near_misses_still_fail_loudly() -> None:
    # misspelled root: no interpolation token, still a loud error
    with pytest.raises(WorkflowRefError):
        resolve_structure("$triger.mr_id", _ctx())


def test_embedded_near_miss_fails_loudly() -> None:
    # The whole-string typo above used to raise while the SAME typo
    # embedded in a longer string survived as a literal — so a workflow
    # pushed to a branch named `d3bs/$tirgger.mr_id`.
    with pytest.raises(WorkflowRefError, match=r"\$tirgger\.mr_id"):
        resolve_structure("d3bs/$tirgger.mr_id", _ctx())
    # legacy-pipeline roots are near-misses too
    with pytest.raises(WorkflowRefError, match=r"\$stages\.x\.outputs"):
        resolve_structure("see $stages.x.outputs.y", _ctx())


def test_valid_token_does_not_mask_a_near_miss() -> None:
    # the resolvable token must not consume the error case beside it
    with pytest.raises(WorkflowRefError, match=r"\$tirgger\.x"):
        resolve_structure("$trigger.mr_id/$tirgger.x", _ctx())


def test_near_miss_check_ignores_dollars_that_are_not_refs() -> None:
    # No dotted path => not a reference attempt. These must stay literal,
    # or every shell snippet and price in a commit message would break.
    for literal in (
        "echo $HOME",
        "run $(make test)",
        "node ${NODE_MAJOR}.x",
        "awk '{print $1}'",
        "ends with $",
    ):
        assert resolve_structure(literal, _ctx()) == literal


def test_escaped_near_miss_stays_literal() -> None:
    # `$$` is the documented out for text that really does look like a ref
    assert resolve_structure("$$stages.x.outputs.y", _ctx()) == "$stages.x.outputs.y"


def test_whole_refs_keep_exact_semantics() -> None:
    # bare roots and dict-valued whole refs are untouched by interpolation
    assert resolve_structure("$trigger", _ctx()) == _ctx()["trigger"]
    assert resolve_structure("$nodes.nap.outputs", _ctx()) == {}
