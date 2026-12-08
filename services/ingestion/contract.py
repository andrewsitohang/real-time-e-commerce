"""Ordered staging columns and their operational destinations."""
from datetime import datetime
from decimal import Decimal, InvalidOperation
import re
from zoneinfo import ZoneInfo

# Source fields explicitly follow Olist CSV headers, including the misspellings.
SOURCE = {
    "customers": "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state".split(),
    "sellers": "seller_id seller_zip_code_prefix seller_city seller_state".split(),
    "products": "product_id product_category_name product_name_lenght product_description_lenght product_photos_qty product_weight_g product_length_cm product_height_cm product_width_cm".split(),
    "orders": "order_id customer_id order_status order_purchase_timestamp order_approved_at order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date".split(),
    "order_items": "order_id order_item_id product_id seller_id shipping_limit_date price freight_value".split(),
    "order_payments": "order_id payment_sequential payment_type payment_installments payment_value".split(),
}
TARGET = {
    "customers": "customer_id customer_unique_id zip_prefix city state",
    "sellers": "seller_id zip_prefix city state",
    "products": "product_id category name_length description_length photos weight_g length_cm height_cm width_cm",
    "orders": "order_id customer_id status purchased_at approved_at delivered_carrier_at delivered_customer_at estimated_delivery_at",
    "order_items": "order_id order_item_id product_id seller_id shipping_limit_at price freight_value",
    "order_payments": "order_id payment_sequential payment_type installments amount",
}
KEYS = {
    "customers": "customer_id", "sellers": "seller_id", "products": "product_id",
    "orders": "order_id", "order_items": "order_id,order_item_id",
    "order_payments": "order_id,payment_sequential",
}
STATES = set("AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split())

def convert(field, value):
    value = value.strip() if value is not None else ""
    if not value:
        if field in {"category","name_length","description_length","photos","weight_g","length_cm",
                     "height_cm","width_cm","approved_at","delivered_carrier_at","delivered_customer_at",
                     "estimated_delivery_at","shipping_limit_at"}:
            return None
        raise ValueError(f"missing {field}")
    if field == "zip_prefix":
        if not re.fullmatch("[0-9]{1,5}", value):
            raise ValueError("invalid ZIP")
        return value.zfill(5)
    if field in {"order_id","customer_id","customer_unique_id","seller_id","product_id"}:
        if not re.fullmatch("[a-f0-9]{32}", value):
            raise ValueError(f"invalid {field}")
    elif field.endswith("_at"):
        return datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=ZoneInfo("America/Sao_Paulo"))
    elif field in {"price","amount","freight_value"}:
        try:
            amount = Decimal(value)
            if not amount.is_finite() or not 0 <= amount < 10**12 or amount != amount.quantize(Decimal(".01")):
                raise ValueError(f"invalid {field}")
            return amount
        except InvalidOperation as exc:
            raise ValueError(f"invalid {field}") from exc
    elif field == "state":
        if value.upper() not in STATES:
            raise ValueError("invalid state")
        return value.upper()
    elif field == "status":
        if value not in {"created","approved","invoiced","processing","shipped","delivered","unavailable","canceled"}:
            raise ValueError("invalid order status")
    elif field not in {"city","category","payment_type"}:
        if not re.fullmatch("[0-9]+(?:\\.0+)?", value):
            raise ValueError(f"invalid {field}")
        number = int(value.split(".")[0])
        if number > 2147483647 or (field in {"order_item_id","payment_sequential"} and number == 0):
            raise ValueError(f"invalid {field}")
        return number
    return value
