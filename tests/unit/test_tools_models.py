"""Recorder-tool argument model validators added for H6: any field posted
verbatim to a provider (GitLab/GitHub/Jira) REJECTS a dangerous shape
(quick-action lines, mass mentions) instead of silently carrying it
through — the model gets a validation-error repair bounce, the same
pattern already used for `branch_name`/`commit_message`.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from d3bs.core.tools import (
    CIDiagnosisArgs,
    CommentDecisionArgs,
    EscalationArgs,
    MRMetadataArgs,
)

_DANGEROUS_TEXTS = [
    "looks good\n/approve\n/merge",
    "/merge",
    "please review this @all",
]


def _valid_mr_kwargs(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "title": "Fix login bug",
        "body": "Closes ABC-1",
        "branch_name": "d3bs/fix-abc-1-login",
        "commit_message": "fix(abc-1): reject expired session tokens",
    }
    base.update(overrides)
    return base


@pytest.mark.parametrize("dangerous", _DANGEROUS_TEXTS)
def test_mr_metadata_body_rejects_dangerous_text(dangerous: str) -> None:
    with pytest.raises(ValidationError, match="body"):
        MRMetadataArgs(**_valid_mr_kwargs(body=dangerous))


@pytest.mark.parametrize("dangerous", _DANGEROUS_TEXTS)
def test_mr_metadata_follow_up_comment_rejects_dangerous_text(dangerous: str) -> None:
    with pytest.raises(ValidationError, match="follow_up_comment"):
        MRMetadataArgs(**_valid_mr_kwargs(follow_up_comment=dangerous))


def test_mr_metadata_accepts_clean_text() -> None:
    args = MRMetadataArgs(**_valid_mr_kwargs(follow_up_comment="please take a look"))
    assert args.follow_up_comment == "please take a look"


def test_mr_metadata_empty_follow_up_comment_is_fine() -> None:
    # Empty string is the "don't post" sentinel — must not be rejected.
    args = MRMetadataArgs(**_valid_mr_kwargs(follow_up_comment=""))
    assert args.follow_up_comment == ""


@pytest.mark.parametrize("dangerous", _DANGEROUS_TEXTS)
def test_comment_decision_reply_body_rejects_dangerous_text(dangerous: str) -> None:
    with pytest.raises(ValidationError, match="reply_body"):
        CommentDecisionArgs(
            comment_id="1", classification="question", reply_body=dangerous
        )


def test_comment_decision_accepts_clean_reply() -> None:
    args = CommentDecisionArgs(
        comment_id="1", classification="question", reply_body="because X, see the docstring"
    )
    assert args.reply_body.startswith("because X")


@pytest.mark.parametrize("dangerous", _DANGEROUS_TEXTS)
def test_escalation_reason_rejects_dangerous_text(dangerous: str) -> None:
    with pytest.raises(ValidationError, match="reason"):
        EscalationArgs(reason=dangerous)


def test_escalation_accepts_clean_reason() -> None:
    args = EscalationArgs(reason="tests fail after 4 attempts: import error in foo.py")
    assert args.severity == "medium"


@pytest.mark.parametrize("dangerous", _DANGEROUS_TEXTS)
def test_ci_diagnosis_summary_rejects_dangerous_text(dangerous: str) -> None:
    # summary has min_length=30 — pad the dangerous payload so the length
    # constraint doesn't mask the assertion under test.
    padded = dangerous + " " + ("x" * 40)
    with pytest.raises(ValidationError, match="summary"):
        CIDiagnosisArgs(summary=padded)


def test_ci_diagnosis_accepts_clean_summary() -> None:
    args = CIDiagnosisArgs(summary="CI is red because the branch is 12 commits behind main.")
    assert args.confidence == "medium"
