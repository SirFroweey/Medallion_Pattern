"""Sample tenants and rows shared by the delivery tests."""

from pipeline.config import ROOT

AWS_CONFIG = ROOT / "aws" / "tenants" / "aws_demo" / "config.json"


def run(value):
    return f"{value:032x}"


def customer(customer_id, spent=0):
    return {
        "customer_id": customer_id,
        "name": "A",
        "email": "a@example.com",
        "address": "A St",
        "total_spent": spent,
        "order_count": 1 if spent else 0,
    }
