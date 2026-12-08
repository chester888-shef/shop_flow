from app.models import Stock, Warehouse
from app.services import _distance_km, plan_product_reservation


def stock(warehouse_id, on_hand, reserved=0):
    return Stock(product_id=1, warehouse_id=warehouse_id, on_hand=on_hand, reserved=reserved)


def test_position_is_split_across_warehouses_in_the_given_order():
    plan = plan_product_reservation([stock(1, 2, reserved=1), stock(2, 0), stock(3, 5)], 4)
    assert [(row.warehouse_id, quantity) for row, quantity in plan] == [(1, 1), (3, 3)]


def test_shortage_produces_no_partial_plan():
    assert plan_product_reservation([stock(1, 2)], 3) is None


def test_distance_orders_warehouses():
    kyiv = Warehouse(id=1, latitude=50.45, longitude=30.52)
    lviv = Warehouse(id=2, latitude=49.84, longitude=24.03)
    assert _distance_km(50.4, 30.5, kyiv) < _distance_km(50.4, 30.5, lviv)
    assert 450 < _distance_km(50.45, 30.52, lviv) < 490
