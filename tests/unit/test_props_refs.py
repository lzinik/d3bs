"""Property tests for `core/workflow/refs.py` (PR 2.7).

These test the CONTRACT documented in refs.py's module docstring and
ARCHITECTURE.md, not `WorkflowEngine` internals — they should survive the
PR 2.1/2.2 store/engine rewrite untouched, since `refs.py` itself is not
being rewritten this phase.

Grammar under test:
  - whole-string refs: ``$trigger.<path>`` / ``$nodes.<path>`` / ``$run.<path>``
  - embedded refs inside longer strings, `$$` escapes a literal `$`
  - a dotted `$<word>.<word>` whose root isn't trigger/nodes/run is a typo,
    rejected loudly both whole-string and embedded
  - `_`-prefixed path segments never resolve (blocks `__class__`-style
    escapes)
"""

from __future__ import annotations

from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from d3bs.core.workflow.refs import (
    WorkflowRefError,
    resolve_ref,
    resolve_value,
)
from d3bs.core.workflow.schema import WorkflowValidationError, load_workflow_doc

_KNOWN_ROOTS = ("trigger", "nodes", "run")

# Path-segment alphabet shared by whole-ref and embedded forms (word chars
# only, no hyphens — see the module docstring: hyphens are legal in
# whole-ref segments for backcompat but NOT in the embedded token regex,
# so a hyphenated segment would make whole-ref and embedded-ref disagree
# by construction; excluded here on purpose for the agreement invariant).
_segment = st.text(
    alphabet=st.characters(whitelist_categories=("Ll", "Lu", "Nd"), max_codepoint=0x7A),
    min_size=1, max_size=8,
).filter(lambda s: s.isascii() and s.isidentifier() and not s.startswith("_"))

_scalar = st.one_of(
    st.text(alphabet=st.characters(blacklist_characters="$", max_codepoint=0x2603), max_size=20),
    st.integers(min_value=-(10**6), max_value=10**6),
    st.floats(allow_nan=False, allow_infinity=False, width=32),
    st.booleans(),
)


@st.composite
def _ctx_with_scalar_path(draw: st.DrawFn, root: str) -> tuple[dict[str, Any], list[str], Any]:
    """A ({root: nested dict}, path-to-a-scalar-leaf, that leaf value)."""
    depth = draw(st.integers(min_value=1, max_value=3))
    path = [draw(_segment) for _ in range(depth)]
    leaf = draw(_scalar)
    node: Any = leaf
    for key in reversed(path):
        node = {key: node}
    return node, path, leaf


@given(root=st.sampled_from(_KNOWN_ROOTS), data=st.data())
def test_whole_ref_and_embedded_ref_agree_on_scalars(root: str, data: st.DataObject) -> None:
    body, path, leaf = data.draw(_ctx_with_scalar_path(root))
    ctx: dict[str, Any] = {"trigger": {}, "nodes": {}, "run": {}}
    ctx[root] = body
    ref = "$" + root + "".join(f".{p}" for p in path)

    whole = resolve_ref(ref, ctx)
    assert whole == leaf

    # Wrap in a small fixed-safe boundary so the embedded-token regex
    # cannot merge the wrapper text into the last path segment (it has no
    # word-boundary anchor — a suffix starting with a word char would
    # extend the match). See refs._EMBED_RE's segment charset.
    wrapped = f"prefix-{ref}!suffix"
    embedded = resolve_value(wrapped, ctx)
    assert embedded == f"prefix-{whole}!suffix"


@given(
    prefix=st.text(alphabet="abcXYZ019-_ ", max_size=6),
    n_pairs=st.integers(min_value=1, max_value=3),
)
def test_dollar_escapes_round_trip(prefix: str, n_pairs: int) -> None:
    """`$$` always decodes to one literal `$` — any number of `$$` pairs
    back to back, escaping any literal text (a would-be reference-shaped
    literal included, via the dedicated near-miss-escape test below)."""
    value = f"{prefix}{'$$' * n_pairs}x-not-a-ref"
    resolved = resolve_value(value, {"trigger": {}, "nodes": {}, "run": {}})
    assert resolved == f"{prefix}{'$' * n_pairs}x-not-a-ref"


@given(root=st.sampled_from(_KNOWN_ROOTS), seg=_segment)
def test_escaping_a_reference_shaped_literal_round_trips(root: str, seg: str) -> None:
    """A literal that DOES look like a reference (`$$trigger.x`) survives
    as text once escaped — the documented out for "for a genuine literal
    that does look like a reference"."""
    ref_shaped = f"{root}.{seg}"
    value = f"$${ref_shaped}"
    resolved = resolve_value(value, {"trigger": {}, "nodes": {}, "run": {}})
    assert resolved == f"${ref_shaped}"


@given(
    tail=st.text(alphabet=st.characters(whitelist_categories=("Ll",), max_codepoint=0x7A), min_size=1, max_size=6),
)
def test_dotless_dollar_forms_pass_through_when_embedded(tail: str) -> None:
    """`$HOME`, `$5`, `foo$`, `$(cmd)`, `${VAR}` have no dot after the
    identifier, so they never look like a `$trigger`/`$nodes`/`$run`
    attempt — embedded in a longer string (the realistic shape: a shell
    snippet, a price, a commit message) they must pass through untouched.

    NOTE: this holds only when embedded — a value that IS *exactly*
    `"$HOME"` with nothing else around it still goes through the legacy
    flat resolver's fallback (`refs.resolve_ref` / `pipeline._resolve_ref`,
    which treats ANY leading `$` as an attempted reference, dot or not)
    and raises. That fallback is `refs.py`'s documented single point of
    truth for the dotted walk, not a bug this test asserts around.
    """
    for value in (
        f"echo ${tail}", f"price is $5{tail}", f"{tail}$ trailing",
        f"run $({tail})", f"node ${{{tail}}}",
    ):
        assert resolve_value(value, {"trigger": {}, "nodes": {}, "run": {}}) == value


# ---------------------------------------------------------------------------
#  Unknown-root typos: rejected loudly, both whole-string and embedded, AND
#  at document load time (schema.py's static scan over node with:/inputs).
# ---------------------------------------------------------------------------

_bad_root = st.text(
    alphabet=st.characters(whitelist_categories=("Ll",), max_codepoint=0x7A), min_size=1, max_size=10
).filter(lambda s: s.isascii() and s.isidentifier() and s not in _KNOWN_ROOTS)


@given(root=_bad_root, seg=_segment)
def test_unknown_root_rejected_at_resolution_whole_and_embedded(root: str, seg: str) -> None:
    ref = f"${root}.{seg}"
    ctx: dict[str, Any] = {"trigger": {}, "nodes": {}, "run": {}}

    try:
        resolve_value(ref, ctx)
    except WorkflowRefError:
        pass
    else:
        raise AssertionError(f"expected WorkflowRefError for whole-string {ref!r}")

    embedded = f"branch: d3bs/{ref}-suffix"
    try:
        resolve_value(embedded, ctx)
    except WorkflowRefError:
        pass
    else:
        raise AssertionError(f"expected WorkflowRefError for embedded {embedded!r}")


@given(root=_bad_root, seg=_segment)
def test_unknown_root_rejected_at_load(root: str, seg: str) -> None:
    doc = {
        "workflow": "typo-wf",
        "nodes": [
            {
                "id": "n",
                "type": "action",
                "action": "sidefx.write",
                "with": {"arg": f"${root}.{seg}"},
            }
        ],
        "edges": [{"from": "n", "to": "done"}],
        "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
    }
    try:
        load_workflow_doc(doc)
    except WorkflowValidationError:
        pass
    else:
        raise AssertionError(f"expected WorkflowValidationError for ${root}.{seg}")


# ---------------------------------------------------------------------------
#  Underscore-prefixed segments (any position) never resolve.
# ---------------------------------------------------------------------------


@given(
    root=st.sampled_from(_KNOWN_ROOTS),
    before=st.lists(_segment, max_size=2),
    bad_seg=_segment.map(lambda s: "_" + s),
    after=st.lists(_segment, max_size=2),
)
def test_underscore_segment_never_resolves(
    root: str, before: list[str], bad_seg: str, after: list[str]
) -> None:
    parts = [*before, bad_seg, *after]
    ref = "$" + root + "".join(f".{p}" for p in parts)
    ctx: dict[str, Any] = {"trigger": {}, "nodes": {}, "run": {}}
    try:
        resolve_ref(ref, ctx)
    except WorkflowRefError:
        pass
    else:
        raise AssertionError(f"expected WorkflowRefError for underscore segment in {ref!r}")


@given(root=st.sampled_from(_KNOWN_ROOTS), bad_seg=_segment.map(lambda s: "_" + s))
def test_underscore_segment_never_resolves_embedded(root: str, bad_seg: str) -> None:
    ref = f"${root}.{bad_seg}"
    ctx: dict[str, Any] = {"trigger": {}, "nodes": {}, "run": {}}
    embedded = f"prefix-{ref}!suffix"
    try:
        resolve_value(embedded, ctx)
    except WorkflowRefError:
        pass
    else:
        raise AssertionError(f"expected WorkflowRefError for underscore segment in {embedded!r}")


# ---------------------------------------------------------------------------
#  Near-miss known-root prefixes (documented examples): rejected, not
#  silently treated as literals.
# ---------------------------------------------------------------------------


@given(st.sampled_from(["$triger.x", "$stages.x.y", "$trigger_.x", "$Trigger.x"]))
def test_documented_near_misses_are_rejected(bad_ref: str) -> None:
    ctx: dict[str, Any] = {"trigger": {}, "nodes": {}, "run": {}}
    try:
        resolve_value(bad_ref, ctx)
    except WorkflowRefError:
        pass
    else:
        raise AssertionError(f"expected WorkflowRefError for {bad_ref!r}")
