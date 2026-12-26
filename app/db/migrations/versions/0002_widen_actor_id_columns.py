"""Widen order_events.actor_id and actor_role for webhook event IDs.

Revision ID: 0002_widen_actor_id_columns
Revises: 0001_initial_schema
Create Date: 2026-12-26
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_widen_actor_id_columns"
down_revision: str | Sequence[str] | None = "0001_initial_schema"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.alter_column(
        "order_events",
        "actor_id",
        existing_type=sa.String(length=36),
        type_=sa.String(length=128),
        existing_nullable=True,
    )
    op.alter_column(
        "order_events",
        "actor_role",
        existing_type=sa.String(length=24),
        type_=sa.String(length=32),
        existing_nullable=True,
    )


def downgrade() -> None:
    op.alter_column(
        "order_events",
        "actor_role",
        existing_type=sa.String(length=32),
        type_=sa.String(length=24),
        existing_nullable=True,
    )
    op.alter_column(
        "order_events",
        "actor_id",
        existing_type=sa.String(length=128),
        type_=sa.String(length=36),
        existing_nullable=True,
    )
