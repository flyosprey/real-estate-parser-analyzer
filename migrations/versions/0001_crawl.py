"""Create the crawl registry, fetch jobs and transactional outbox."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0001_crawl"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    op.execute("CREATE SCHEMA crawl")
    op.create_table(
        "targets",
        sa.Column("id", sa.BigInteger(), sa.Identity(), primary_key=True),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("source_url_key", sa.Text(), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("source", "source_url_key", name="uq_targets_source_key"),
        schema="crawl",
    )
    op.create_table(
        "fetch_jobs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("target_id", sa.BigInteger(), sa.ForeignKey("crawl.targets.id"), nullable=False),
        sa.Column("run_id", sa.Uuid(), nullable=False),
        sa.Column("capture_id", sa.Uuid(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True)),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.Text()),
        sa.Column("raw_key", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("target_id", "run_id", name="uq_fetch_jobs_target_run"),
        sa.UniqueConstraint("capture_id", name="uq_fetch_jobs_capture"),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'retry_wait', 'captured', 'failed')",
            name="ck_fetch_jobs_status",
        ),
        sa.CheckConstraint("attempts >= 0", name="ck_fetch_jobs_attempts"),
        schema="crawl",
    )
    op.create_index(
        "ix_fetch_jobs_retry_due",
        "fetch_jobs",
        ["next_attempt_at"],
        schema="crawl",
        postgresql_where=sa.text("status = 'retry_wait'"),
    )
    op.create_index(
        "ix_fetch_jobs_lease_expiry",
        "fetch_jobs",
        ["lease_expires_at"],
        schema="crawl",
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_table(
        "outbox",
        sa.Column("event_id", sa.Uuid(), primary_key=True),
        sa.Column("routing_key", sa.Text(), nullable=False),
        sa.Column("payload", JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("published_at", sa.DateTime(timezone=True)),
        schema="crawl",
    )
    op.create_index(
        "ix_outbox_unpublished",
        "outbox",
        ["created_at", "event_id"],
        schema="crawl",
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_table("outbox", schema="crawl")
    op.drop_table("fetch_jobs", schema="crawl")
    op.drop_table("targets", schema="crawl")
    op.execute("DROP SCHEMA crawl")
