import os
import uuid
from decimal import Decimal
from openpyxl import load_workbook
from app.main import write_export


def test_csv_export():
    path = write_export("CSV", [{"order": "ORD-1", "amount": 100}])
    try:
        with open(path, encoding="utf-8-sig") as source:
            assert source.read().startswith("order,amount")
    finally:
        os.unlink(path)


def test_xlsx_export_normalizes_database_values():
    path = write_export("XLSX", [{"id": uuid.uuid4(), "amount": Decimal("10.50")}])
    try:
        sheet = load_workbook(path).active
        assert sheet["A2"].value
        assert sheet["B2"].value == 10.5
    finally:
        os.unlink(path)