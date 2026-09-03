"""Non-versioned, always-idempotent Postgres statements for the hosted
backend — operational data, not schema DDL.

The actual schema DDL lives in numbered modules under
``hosted/migrations/`` (see that package's docstring); this module
holds the handful of statements ``init_pg`` (hosted/pg.py) re-applies
on EVERY boot regardless of migration state, because they seed or fix
up data rather than change structure:

- ``DEFAULT_TENANT_SEED`` / ``ROTATE_INSECURE_DEFAULT_TOKEN`` — the M7
  fix (a fresh DB gets a suspended ``default`` tenant with a random
  token; a DB seeded before that fix gets rotated the same way).
- ``VECTOR_SCHEMA`` — the pgvector-dependent columns on
  ``context_documents``, applied only when ``CREATE EXTENSION vector``
  succeeds (pgvector is optional; the context store degrades to
  lexical-only search without it).
"""

from __future__ import annotations

#: M7: the seeded ``default`` tenant used to ship active with a fixed,
#: public ``webhook_token='default-local'`` — a valid webhook URL any
#: reader of this file (or the docs) already knows, live in every fresh
#: hosted DB. It now seeds ``suspended`` with a random token generated
#: at init time ($1, from ``secrets.token_urlsafe`` in ``pg.py``) so a
#: fresh install exposes no usable endpoint until an operator opts in
#: with ``d3bs tenant activate default`` (or ``create``s a real tenant).
DEFAULT_TENANT_SEED = """
INSERT INTO tenants (tenant_id, display_name, webhook_token, status)
VALUES ('default', 'Default', $1, 'suspended')
ON CONFLICT (tenant_id) DO NOTHING;
"""

#: Idempotent remediation for a DB seeded before the M7 fix: any
#: ``default`` tenant still holding the literal ``'default-local'``
#: token — which only ever got there from the old insecure seed, never
#: from a real operator action — is rotated to a fresh random token
#: ($1) and suspended. A no-op once applied (the WHERE clause stops
#: matching), safe to re-run on every ``init_pg``.
ROTATE_INSECURE_DEFAULT_TOKEN = """
UPDATE tenants SET webhook_token = $1, status = 'suspended'
WHERE tenant_id = 'default' AND webhook_token = 'default-local';
"""

#: Applied by init_pg ONLY when `CREATE EXTENSION vector` succeeded —
#: the baseline migration stays extension-free so hosted databases
#: without pgvector keep working (lexical search). Dimensionless
#: `vector` + per-row model: any embedding model fits; semantic search
#: filters to rows embedded under the CURRENT model (dimension safety).
VECTOR_SCHEMA = """
ALTER TABLE context_documents ADD COLUMN IF NOT EXISTS embedding vector;
ALTER TABLE context_documents ADD COLUMN IF NOT EXISTS embedding_model TEXT;
"""
