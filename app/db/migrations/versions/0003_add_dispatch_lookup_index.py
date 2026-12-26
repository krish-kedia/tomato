"""Add composite index on dispatch_offers(rider_id, status, expires_at).

Revision ID: 0003_add_dispatch_lookup_index
Revises: 0002_widen_actor_id_columns
Create Date: 2026-12-26
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003_add_dispatch_lookup_index"
down_revision: str | Sequence[str] | None = "0002_widen_actor_id_columns"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_dispatch_offers_rider_status_exp",
        "dispatch_offers",
        ["rider_id", "status", "expires_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_dispatch_offers_rider_status_exp", table_name="dispatch_offers")
