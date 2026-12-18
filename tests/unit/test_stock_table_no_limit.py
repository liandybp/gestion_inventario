"""La tabla de inventario muestra todos los productos (sin tope de 200) y los filtros no pierden filas."""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.auth import hash_password
from app.db import Base
from app.deps import session_dep
from app.main import app
from app.models import Business, Product, User

TOTAL = 250


@pytest.fixture
def client_with_many_products():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine)
    Session = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    db = Session()
    biz = Business(code="test", name="Test Business")
    db.add(biz)
    db.flush()
    db.add(User(username="admin", password_hash=hash_password("admin"), role="admin",
                is_active=True, business_id=biz.id))
    for i in range(TOTAL):
        db.add(Product(
            business_id=biz.id, sku=f"SKU-{i:04d}", name=f"Producto {i:04d}",
            category="ZZZ" if i == TOTAL - 1 else "AAA",
            min_stock=1, unit_of_measure="ud", default_purchase_cost=1.0,
            default_sale_price=3.0, lead_time_days=2,
        ))
    db.commit()
    db.close()

    def _override():
        s = Session()
        try:
            yield s
        finally:
            s.close()

    app.dependency_overrides[session_dep] = _override
    try:
        client = TestClient(app)
        resp = client.post("/ui/login", data={"username": "admin", "password": "admin"},
                           follow_redirects=False)
        assert resp.status_code in (302, 303)
        yield client
    finally:
        app.dependency_overrides.clear()
        engine.dispose()


def test_stock_table_shows_all_products(client_with_many_products) -> None:
    html = client_with_many_products.get("/ui/stock-table").text
    for i in (0, 199, 200, TOTAL - 1):
        assert f"SKU-{i:04d}" in html


def test_category_filter_finds_product_beyond_first_200(client_with_many_products) -> None:
    html = client_with_many_products.get("/ui/stock-table", params={"category": "ZZZ"}).text
    assert f"SKU-{TOTAL - 1:04d}" in html


def test_inventory_tab_datalist_lists_all_products(client_with_many_products) -> None:
    html = client_with_many_products.get("/ui/tabs/inventory").text
    assert f"SKU-{TOTAL - 1:04d}" in html
