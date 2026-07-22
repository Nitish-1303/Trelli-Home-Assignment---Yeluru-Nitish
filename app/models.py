from pydantic import BaseModel
from typing import Dict, Any, Optional
from enum import Enum

class OrderState(str, Enum):
    RECEIVED = "RECEIVED"
    VALIDATED = "VALIDATED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    PAYMENT_CHARGED = "PAYMENT_CHARGED"
    SHIPPING = "SHIPPING"
    SHIPPED = "SHIPPED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"

class EventType(str, Enum):
    ORDER_RECEIVED = "ORDER_RECEIVED"
    ORDER_VALIDATED = "ORDER_VALIDATED"
    APPROVAL_REQUESTED = "APPROVAL_REQUESTED"
    PAYMENT_CHARGED = "PAYMENT_CHARGED"
    SHIPPING_STARTED = "SHIPPING_STARTED"
    PACKAGE_PREPARED = "PACKAGE_PREPARED"
    DISPATCH_FAILED = "DISPATCH_FAILED"
    ORDER_SHIPPED = "ORDER_SHIPPED"
    ORDER_CANCELLED = "ORDER_CANCELLED"

class CreateOrderRequest(BaseModel):
    id: str
    items_json: Dict[str, Any]
    address_json: Optional[Dict[str, Any]] = None

class AddressUpdatePayload(BaseModel):
    address: str

class OrderResponse(BaseModel):
    id: str
    state: str
    address_json: Optional[Dict[str, Any]]
    items_json: Dict[str, Any]
