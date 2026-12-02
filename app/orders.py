"""Хранилище заявок в памяти: одна заранее подготовленная заявка."""
ORDERS = {
    "R-1001": {
        "id": "R-1001",
        "well": "Скважина 17-Б",
        "sku": "P-42",
        "quantity": 3,
        "status": "new",
        "description": "Замена штангового насоса",
    },
}


def get_order(order_id: str):
    return ORDERS.get(order_id)
