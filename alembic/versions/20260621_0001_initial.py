"""initial report projections

Revision ID: 20260621_0001
Revises:
Create Date: 2026-06-21
"""
from alembic import op

revision = "20260621_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS report")
    op.execute("CREATE TABLE IF NOT EXISTS report.orders_projection(order_id UUID PRIMARY KEY,order_number TEXT NOT NULL,customer_id UUID,status TEXT NOT NULL,total_amount NUMERIC(18,2) NOT NULL DEFAULT 0,currency CHAR(3) NOT NULL DEFAULT 'THB',occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0)")
    op.execute("CREATE TABLE IF NOT EXISTS report.payments_projection(payment_id UUID PRIMARY KEY,order_id UUID,status TEXT NOT NULL,amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0)")
    op.execute("CREATE TABLE IF NOT EXISTS report.refunds_projection(refund_id UUID PRIMARY KEY,payment_id UUID,order_id UUID,amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0)")
    op.execute("CREATE TABLE IF NOT EXISTS report.invoices_projection(invoice_id UUID PRIMARY KEY,order_id UUID,invoice_number TEXT,total_amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0)")
    op.execute("CREATE TABLE IF NOT EXISTS report.daily_sales(sales_date DATE PRIMARY KEY,gross_sales NUMERIC(18,2) NOT NULL DEFAULT 0,refund_total NUMERIC(18,2) NOT NULL DEFAULT 0,net_sales NUMERIC(18,2) NOT NULL DEFAULT 0,order_count BIGINT NOT NULL DEFAULT 0)")
    op.execute("CREATE TABLE IF NOT EXISTS report.event_inbox(event_id TEXT PRIMARY KEY,received_at TIMESTAMPTZ NOT NULL DEFAULT NOW())")
    op.execute("CREATE TABLE IF NOT EXISTS report.export_jobs(id UUID PRIMARY KEY,report_type TEXT NOT NULL,format TEXT NOT NULL,filters JSONB NOT NULL DEFAULT '{}',status TEXT NOT NULL,file_id UUID,error TEXT,requested_by UUID,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),completed_at TIMESTAMPTZ)")


def downgrade() -> None:
    op.execute("DROP SCHEMA IF EXISTS report CASCADE")