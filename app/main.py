from __future__ import annotations

import asyncio
import csv
import json
import os
import tempfile
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import aio_pika
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from openpyxl import Workbook
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:15432/order-platform")
AUTH_URL = os.getenv("AUTH_SERVICE_URL", "http://localhost:3001").rstrip("/")
ORDER_URL = os.getenv("ORDER_SERVICE_URL", "http://localhost:3005").rstrip("/")
STORAGE_URL = os.getenv("STORAGE_SERVICE_URL", "http://localhost:3007").rstrip("/")
RABBIT_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
CLIENT_ID = os.getenv("SERVICE_CLIENT_ID", "report-service")
CLIENT_SECRET = os.getenv("SERVICE_CLIENT_SECRET", "development-report-secret-change-me")
MODE = os.getenv("MODE", "api")
engine = create_async_engine(DATABASE_URL)

DDL = """
CREATE SCHEMA IF NOT EXISTS report;
CREATE TABLE IF NOT EXISTS report.orders_projection(order_id UUID PRIMARY KEY,order_number TEXT NOT NULL,customer_id UUID,status TEXT NOT NULL,total_amount NUMERIC(18,2) NOT NULL DEFAULT 0,currency CHAR(3) NOT NULL DEFAULT 'THB',occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS report.payments_projection(payment_id UUID PRIMARY KEY,order_id UUID,status TEXT NOT NULL,amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS report.refunds_projection(refund_id UUID PRIMARY KEY,payment_id UUID,order_id UUID,amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS report.invoices_projection(invoice_id UUID PRIMARY KEY,order_id UUID,invoice_number TEXT,total_amount NUMERIC(18,2) NOT NULL,occurred_at TIMESTAMPTZ NOT NULL,event_version BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS report.daily_sales(sales_date DATE PRIMARY KEY,gross_sales NUMERIC(18,2) NOT NULL DEFAULT 0,refund_total NUMERIC(18,2) NOT NULL DEFAULT 0,net_sales NUMERIC(18,2) NOT NULL DEFAULT 0,order_count BIGINT NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS report.event_inbox(event_id TEXT PRIMARY KEY,received_at TIMESTAMPTZ NOT NULL DEFAULT NOW());
CREATE TABLE IF NOT EXISTS report.export_jobs(id UUID PRIMARY KEY,report_type TEXT NOT NULL,format TEXT NOT NULL,filters JSONB NOT NULL DEFAULT '{}',status TEXT NOT NULL,file_id UUID,error TEXT,requested_by UUID,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),completed_at TIMESTAMPTZ);
"""

class ExportInput(BaseModel):
    reportType: str
    format: str
    filters: dict[str, Any] = Field(default_factory=dict)

async def init_db() -> None:
    async with engine.begin() as connection:
        for statement in DDL.split(";"):
            if statement.strip():
                await connection.execute(text(statement))

async def validate_user(authorization: str = Header(default="")) -> dict[str, Any]:
    if not authorization.startswith("Bearer "):
        raise HTTPException(401, "Bearer token is required")
    async with httpx.AsyncClient(timeout=5) as client:
        response = await client.post(f"{AUTH_URL}/api/v1/auth/validate-token", json={"token": authorization[7:]})
    if response.status_code != 200:
        raise HTTPException(401, "Invalid token")
    return response.json()

def require(permission: str):
    async def dependency(user: dict[str, Any] = Depends(validate_user)) -> dict[str, Any]:
        if permission not in user.get("permissions", []):
            raise HTTPException(403, "Insufficient permission")
        return user
    return dependency

@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_db()
    yield
    await engine.dispose()

app = FastAPI(title="Order Platform Report Service", version="1.0", lifespan=lifespan)

@app.get("/api/v1/health")
async def health() -> dict[str, str]:
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    return {"status": "ok"}

@app.get("/api/v1/reports/dashboard")
async def dashboard(_: dict = Depends(require("reports.read"))) -> dict[str, Any]:
    async with engine.connect() as connection:
        orders = (await connection.execute(text("SELECT COALESCE(SUM(CASE WHEN status IN ('PAID','PROCESSING','COMPLETED') THEN total_amount ELSE 0 END),0) gross_sales,COUNT(*) order_count,COALESCE(AVG(total_amount),0) average_order_value FROM report.orders_projection"))).mappings().one()
        payments = (await connection.execute(text("SELECT COALESCE(SUM(amount),0) FROM report.payments_projection WHERE status='CAPTURED'"))).scalar_one()
        refunds = (await connection.execute(text("SELECT COALESCE(SUM(amount),0) FROM report.refunds_projection"))).scalar_one()
        statuses = [dict(row) for row in (await connection.execute(text("SELECT status,COUNT(*) count FROM report.orders_projection GROUP BY status ORDER BY status"))).mappings()]
    return {**dict(orders), "paymentTotal": payments, "refundTotal": refunds, "netSales": orders["gross_sales"] - refunds, "orderStatusBreakdown": statuses}

async def report_rows(kind: str, filters: dict[str, Any] | None = None, limit: int = 100000) -> list[dict[str, Any]]:
    table = {"sales": "daily_sales", "orders": "orders_projection", "payments": "payments_projection"}.get(kind)
    if not table:
        raise HTTPException(400, "Unsupported report type")
    filters = filters or {}
    clauses, params = [], {"limit": limit}
    date_column = "sales_date" if kind == "sales" else "occurred_at"
    for key, operator in (("dateFrom", ">="), ("dateTo", "<=")):
        if filters.get(key):
            clauses.append(f"{date_column} {operator} :{key}")
            params[key] = filters[key]
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    async with engine.connect() as connection:
        rows = await connection.execute(text(f"SELECT * FROM report.{table}{where} ORDER BY {date_column} DESC LIMIT :limit"), params)
        return [dict(row) for row in rows.mappings()]

async def report_response(kind: str, request: Request) -> list[dict[str, Any]]:
    return await report_rows(kind, dict(request.query_params), 1000)

@app.get("/api/v1/reports/sales")
async def sales_report(request: Request, _: dict = Depends(require("reports.read"))) -> list[dict[str, Any]]:
    return await report_response("sales", request)

@app.get("/api/v1/reports/orders")
async def orders_report(request: Request, _: dict = Depends(require("reports.read"))) -> list[dict[str, Any]]:
    return await report_response("orders", request)

@app.get("/api/v1/reports/payments")
async def payments_report(request: Request, _: dict = Depends(require("reports.read"))) -> list[dict[str, Any]]:
    return await report_response("payments", request)

@app.post("/api/v1/reports/exports", status_code=202)
async def create_export(value: ExportInput, user: dict = Depends(require("reports.export"))) -> dict[str, Any]:
    value.format = value.format.upper()
    if value.format not in {"CSV", "XLSX"} or value.reportType not in {"sales", "orders", "payments"}:
        raise HTTPException(400, "Invalid export request")
    job_id = uuid.uuid4()
    async with engine.begin() as connection:
        await connection.execute(text("INSERT INTO report.export_jobs(id,report_type,format,filters,status,requested_by) VALUES (:id,:kind,:format,CAST(:filters AS jsonb),'PENDING',:user)"), {"id": job_id, "kind": value.reportType, "format": value.format, "filters": json.dumps(value.filters), "user": user.get("sub")})
    return {"id": job_id, "status": "PENDING"}

@app.get("/api/v1/reports/exports")
async def list_exports(_: dict = Depends(require("reports.read"))) -> list[dict[str, Any]]:
    async with engine.connect() as connection:
        return [dict(row) for row in (await connection.execute(text("SELECT * FROM report.export_jobs ORDER BY created_at DESC LIMIT 100"))).mappings()]

@app.get("/api/v1/reports/exports/{job_id}")
async def get_export(job_id: uuid.UUID, _: dict = Depends(require("reports.read"))) -> dict[str, Any]:
    async with engine.connect() as connection:
        row = (await connection.execute(text("SELECT * FROM report.export_jobs WHERE id=:id"), {"id": job_id})).mappings().first()
    if not row:
        raise HTTPException(404)
    return dict(row)

@app.post("/api/v1/reports/rebuild", status_code=202)
async def rebuild(_: dict = Depends(require("reports.export"))) -> dict[str, str]:
    asyncio.create_task(rebuild_projection())
    return {"status": "STARTED"}

async def service_token() -> str:
    async with httpx.AsyncClient(timeout=10) as client:
        response = await client.post(f"{AUTH_URL}/api/v1/auth/service-token", json={"clientId": CLIENT_ID, "clientSecret": CLIENT_SECRET})
        response.raise_for_status()
        return response.json()["accessToken"]

async def upsert_order(data: dict[str, Any], occurred_at: datetime, version: int) -> None:
    async with engine.begin() as connection:
        await connection.execute(text("INSERT INTO report.orders_projection(order_id,order_number,customer_id,status,total_amount,currency,occurred_at,event_version) VALUES (:id,:number,:customer,:status,:total,:currency,:at,:version) ON CONFLICT(order_id) DO UPDATE SET order_number=EXCLUDED.order_number,customer_id=EXCLUDED.customer_id,status=EXCLUDED.status,total_amount=EXCLUDED.total_amount,currency=EXCLUDED.currency,occurred_at=EXCLUDED.occurred_at,event_version=EXCLUDED.event_version WHERE report.orders_projection.event_version<EXCLUDED.event_version OR (report.orders_projection.event_version=EXCLUDED.event_version AND report.orders_projection.occurred_at<=EXCLUDED.occurred_at)"), {"id": data["id"], "number": data.get("orderNumber", ""), "customer": data.get("customerId"), "status": data.get("status", "UNKNOWN"), "total": data.get("totalAmount", 0), "currency": data.get("currency", "THB"), "at": occurred_at, "version": version})

async def upsert_simple(table: str, id_column: str, data: dict[str, Any], occurred_at: datetime, version: int) -> None:
    mapping = {
        "payments_projection": ("paymentId", "payment_id,order_id,status,amount", ":id,:order,:status,:amount", "order_id=EXCLUDED.order_id,status=EXCLUDED.status,amount=EXCLUDED.amount", {"order": data.get("orderId"), "status": data.get("status", "CAPTURED"), "amount": data.get("amount", 0)}),
        "refunds_projection": ("refundId", "refund_id,payment_id,order_id,amount", ":id,:payment,:order,:amount", "payment_id=EXCLUDED.payment_id,order_id=EXCLUDED.order_id,amount=EXCLUDED.amount", {"payment": data.get("paymentId"), "order": data.get("orderId"), "amount": data.get("amount", 0)}),
        "invoices_projection": ("invoiceId", "invoice_id,order_id,invoice_number,total_amount", ":id,:order,:number,:amount", "order_id=EXCLUDED.order_id,invoice_number=EXCLUDED.invoice_number,total_amount=EXCLUDED.total_amount", {"order": data.get("orderId"), "number": data.get("invoiceNumber"), "amount": data.get("totalAmount", 0)}),
    }
    source, columns, values, updates, params = mapping[table]
    params.update({"id": data[source], "at": occurred_at, "version": version})
    async with engine.begin() as connection:
        await connection.execute(text(f"INSERT INTO report.{table}({columns},occurred_at,event_version) VALUES ({values},:at,:version) ON CONFLICT({id_column}) DO UPDATE SET {updates},occurred_at=EXCLUDED.occurred_at,event_version=EXCLUDED.event_version WHERE report.{table}.event_version<EXCLUDED.event_version OR (report.{table}.event_version=EXCLUDED.event_version AND report.{table}.occurred_at<=EXCLUDED.occurred_at)"), params)

async def refresh_daily_sales() -> None:
    async with engine.begin() as connection:
        await connection.execute(text("TRUNCATE report.daily_sales"))
        await connection.execute(text("INSERT INTO report.daily_sales(sales_date,gross_sales,order_count) SELECT occurred_at::date,COALESCE(SUM(total_amount),0),COUNT(*) FROM report.orders_projection WHERE status IN ('PAID','PROCESSING','COMPLETED') GROUP BY occurred_at::date"))
        await connection.execute(text("INSERT INTO report.daily_sales(sales_date,refund_total) SELECT occurred_at::date,COALESCE(SUM(amount),0) FROM report.refunds_projection GROUP BY occurred_at::date ON CONFLICT(sales_date) DO UPDATE SET refund_total=EXCLUDED.refund_total"))
        await connection.execute(text("UPDATE report.daily_sales SET net_sales=gross_sales-refund_total"))

async def process_event(message: aio_pika.abc.AbstractIncomingMessage) -> None:
    async with message.process(requeue=False):
        envelope = json.loads(message.body)
        event_id = envelope.get("eventId")
        if not event_id:
            return
        async with engine.connect() as connection:
            if (await connection.execute(text("SELECT 1 FROM report.event_inbox WHERE event_id=:id"), {"id": event_id})).first():
                return
        name, data = envelope.get("eventName", ""), envelope.get("data", {})
        occurred = datetime.fromisoformat(envelope["occurredAt"].replace("Z", "+00:00"))
        version = int(data.get("version", 0))
        if name.startswith("order."):
            await upsert_order(data, occurred, version)
        elif name in {"payment.captured", "payment.voided"}:
            await upsert_simple("payments_projection", "payment_id", data, occurred, version)
        elif name == "refund.succeeded":
            await upsert_simple("refunds_projection", "refund_id", data, occurred, version)
        elif name == "invoice.issued":
            await upsert_simple("invoices_projection", "invoice_id", data, occurred, version)
        if name.startswith("order.") or name in {"payment.captured", "payment.voided", "refund.succeeded"}:
            await refresh_daily_sales()
        async with engine.begin() as connection:
            await connection.execute(text("INSERT INTO report.event_inbox(event_id) VALUES (:id) ON CONFLICT DO NOTHING"), {"id": event_id})

async def rebuild_projection() -> None:
    token = await service_token()
    async with httpx.AsyncClient(timeout=30, headers={"Authorization": f"Bearer {token}"}) as client:
        page = 1
        async with engine.begin() as connection:
            await connection.execute(text("TRUNCATE report.orders_projection,report.payments_projection,report.refunds_projection,report.invoices_projection,report.daily_sales"))
        while True:
            response = await client.get(f"{ORDER_URL}/api/v1/orders", params={"page": page, "pageSize": 100})
            response.raise_for_status()
            payload = response.json()
            for order in payload["data"]:
                event_time = datetime.fromisoformat(order["updatedAt"].replace("Z", "+00:00"))
                version = int(order.get("version", 0))
                await upsert_order(order, event_time, version)
                for payment in order.get("payments", []):
                    await upsert_simple("payments_projection", "payment_id", {"paymentId": payment["id"], "orderId": order["id"], "status": payment["status"], "amount": payment["amount"]}, event_time, version)
                invoice = order.get("invoice")
                if invoice:
                    await upsert_simple("invoices_projection", "invoice_id", {"invoiceId": invoice["id"], "orderId": order["id"], "invoiceNumber": invoice["invoiceNumber"], "totalAmount": invoice["totalAmount"]}, event_time, version)
            if page >= payload["pagination"]["totalPages"]:
                return
            page += 1

def export_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False)
    return value
def write_export(file_format: str, rows: list[dict[str, Any]]) -> str:
    suffix = ".xlsx" if file_format == "XLSX" else ".csv"
    handle, path = tempfile.mkstemp(suffix=suffix)
    os.close(handle)
    columns = list(rows[0].keys()) if rows else ["empty"]
    if file_format == "XLSX":
        workbook = Workbook()
        sheet = workbook.active
        assert sheet is not None
        sheet.append(columns)
        for row in rows:
            sheet.append([export_value(row.get(column)) for column in columns])
        workbook.save(path)
    else:
        with open(path, "w", newline="", encoding="utf-8-sig") as target:
            writer = csv.DictWriter(target, fieldnames=columns)
            writer.writeheader()
            writer.writerows([{column: export_value(row.get(column)) for column in columns} for row in rows])
    return path

async def publish_completed(job: dict[str, Any], file_id: str) -> None:
    connection = await aio_pika.connect_robust(RABBIT_URL)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        exchange = await channel.declare_exchange("order-platform.events", aio_pika.ExchangeType.TOPIC, durable=True)
        envelope = {"eventId": str(uuid.uuid4()), "eventName": "report.export.completed", "version": "1.0", "occurredAt": datetime.now(UTC).isoformat(), "source": "report-service", "correlationId": str(job["id"]), "actorId": str(job["requested_by"] or ""), "data": {"exportId": str(job["id"]), "fileId": file_id, "reportType": job["report_type"]}}
        await exchange.publish(aio_pika.Message(body=json.dumps(envelope).encode(), delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key="report.export.completed")

async def export_loop() -> None:
    while True:
        async with engine.connect() as connection:
            job = (await connection.execute(text("SELECT * FROM report.export_jobs WHERE status='PENDING' ORDER BY created_at LIMIT 1"))).mappings().first()
        if not job:
            await asyncio.sleep(3)
            continue
        try:
            async with engine.begin() as connection:
                await connection.execute(text("UPDATE report.export_jobs SET status='PROCESSING' WHERE id=:id AND status='PENDING'"), {"id": job["id"]})
            rows = await report_rows(job["report_type"], dict(job["filters"]))
            path = write_export(job["format"], rows)
            token = await service_token()
            async with httpx.AsyncClient(timeout=60) as client:
                with open(path, "rb") as source:
                    response = await client.post(f"{STORAGE_URL}/api/v1/files", headers={"Authorization": f"Bearer {token}"}, data={"category": "REPORT_EXPORT", "entityType": "REPORT_EXPORT", "entityId": str(job["id"])}, files={"file": (os.path.basename(path), source)})
                response.raise_for_status()
                file_id = response.json()["id"]
            os.unlink(path)
            async with engine.begin() as connection:
                await connection.execute(text("UPDATE report.export_jobs SET status='COMPLETED',file_id=:file,completed_at=NOW() WHERE id=:id"), {"file": file_id, "id": job["id"]})
            await publish_completed(dict(job), file_id)
        except Exception as exc:
            async with engine.begin() as connection:
                await connection.execute(text("UPDATE report.export_jobs SET status='FAILED',error=:error,completed_at=NOW() WHERE id=:id"), {"error": str(exc), "id": job["id"]})

async def worker() -> None:
    await init_db()
    connection = await aio_pika.connect_robust(RABBIT_URL)
    channel = await connection.channel()
    await channel.set_qos(prefetch_count=20)
    exchange = await channel.declare_exchange("order-platform.events", aio_pika.ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue("report-service.events", durable=True, arguments={"x-dead-letter-exchange": "order-platform.events.dead"})
    for key in ["order.*", "payment.*", "refund.*", "invoice.*"]:
        await queue.bind(exchange, routing_key=key)
    asyncio.create_task(export_loop())
    await queue.consume(process_event)
    await asyncio.Future()

if __name__ == "__main__" and MODE == "worker":
    asyncio.run(worker())
