"""Validate records at each boundary of the customer orders pipeline."""

from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

BigInt = Annotated[int, Field(ge=-(2**63), le=2**63 - 1)]
NonNegativeBigInt = Annotated[int, Field(ge=0, le=2**63 - 1)]
# The lakehouse layers dbt builds.
Layer = Literal["bronze", "silver"]


class CustomerFields(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)

    customer_id: BigInt
    name: str
    email: str
    address: str


class JoinedCustomerRow(CustomerFields):
    # Both can be null for a customer with no matching order.
    order_id: BigInt | None
    amount: NonNegativeBigInt | None

    @model_validator(mode="after")
    def check_left_join_pair(self) -> Self:
        if (self.order_id is None) != (self.amount is None):
            raise ValueError("Order ID and amount must both be present or both be null.")
        return self


class Order(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)

    order_id: BigInt
    amount: NonNegativeBigInt


class CustomerSummary(CustomerFields):
    total_spent: NonNegativeBigInt
    order_count: NonNegativeBigInt


class SilverCustomerRow(CustomerSummary):
    """A row on its way to Gold. Only the lakehouse marks deletions; local rows never set the flag."""

    deleted: bool = False


class Customer(CustomerSummary):
    orders: list[Order]

    @model_validator(mode="after")
    def check_orders(self) -> Self:
        if len({order.order_id for order in self.orders}) != len(self.orders):
            raise ValueError("Customer orders must have distinct order IDs.")
        if self.order_count != len(self.orders):
            raise ValueError("order_count must match the number of orders.")
        if self.total_spent != sum(order.amount for order in self.orders):
            raise ValueError("total_spent must match the sum of order amounts.")
        return self


class GoldCustomerRow(CustomerSummary):
    tenant_id: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")]
