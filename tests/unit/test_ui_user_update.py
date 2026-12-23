"""Editar un usuario desde la UI (POST /ui/user/{id}/update).

Regresión: la comprobación de username duplicado encontraba al propio usuario, así que
guardar sin renombrar siempre respondía 409.
"""
from __future__ import annotations

import re
from collections import defaultdict

import pytest
from fastapi.testclient import TestClient

from app.auth import hash_password
from app.deps import session_dep
from app.main import app
from app.models import Business, User
from app.security import get_user_business_ids

CSRF = {"HX-Request": "true"}


@pytest.fixture
def client(db_session, monkeypatch):
    # El límite de intentos de login es global al proceso: contador propio para no
    # depender de los logins de otros tests ni gastarles el cupo.
    monkeypatch.setattr("app.routers.ui_auth._login_attempts", defaultdict(list))
    db_session.add(User(username="admin", password_hash=hash_password("admin"),
                        role="admin", is_active=True))
    db_session.commit()
    app.dependency_overrides[session_dep] = lambda: db_session
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def _seed(client, db_session) -> tuple[User, list[int]]:
    r = client.post("/ui/login", data={"username": "admin", "password": "admin"}, follow_redirects=False)
    assert r.status_code in (200, 302, 303), r.text
    businesses = [Business(code="uno", name="Uno"), Business(code="dos", name="Dos")]
    db_session.add_all(businesses)
    db_session.flush()
    user = User(username="pepe", password_hash=hash_password("x"), role="owner",
                is_active=True, business_id=businesses[0].id)
    db_session.add(user)
    db_session.commit()
    return user, [int(b.id) for b in businesses]


def _update(client, user_id: int, **data):
    return client.post(f"/ui/user/{user_id}/update", data=data, headers=CSRF)


def test_add_business_without_renaming(client, db_session):
    user, bids = _seed(client, db_session)

    r = _update(client, user.id, username="pepe", role="owner", business_ids=bids, is_active="true")

    assert r.status_code == 200, r.text
    assert sorted(get_user_business_ids(db_session, user.id)) == sorted(bids)


def test_username_of_another_user_is_rejected_inside_the_modal(client, db_session):
    user, bids = _seed(client, db_session)
    db_session.add(User(username="otro", password_hash=hash_password("x"), role="admin", is_active=True))
    db_session.commit()

    r = _update(client, user.id, username="otro", role="owner", business_ids=bids, is_active="true")

    assert r.status_code == 409
    assert "ya existe" in r.text
    assert r.headers["HX-Retarget"] == "#user-edit-modal"
    assert r.headers["HX-Reswap"] == "outerHTML"


def test_missing_business_error_is_shown_inside_the_modal(client, db_session):
    user, _ = _seed(client, db_session)

    r = _update(client, user.id, username="pepe", role="owner", is_active="true")

    assert r.status_code == 422
    assert r.headers["HX-Retarget"] == "#user-edit-modal"


def test_unchecked_active_box_deactivates_user(client, db_session):
    user, bids = _seed(client, db_session)

    r = _update(client, user.id, username="pepe", role="owner", business_ids=bids)

    assert r.status_code == 200, r.text
    db_session.refresh(user)
    assert user.is_active is False


def test_error_keeps_what_the_user_submitted(client, db_session):
    user, bids = _seed(client, db_session)

    r = _update(client, user.id, username="admin", role="owner", business_ids=bids, is_active="true")

    assert r.status_code == 409
    for bid in bids:
        assert re.search(rf'name="business_ids" value="{bid}" checked', r.text)
    assert get_user_business_ids(db_session, user.id) == []


@pytest.mark.parametrize("data", [{"role": "admin"}, {"role": "owner", "is_active": "true"}])
def test_admin_cannot_lock_themselves_out(client, db_session, data):
    _, bids = _seed(client, db_session)
    admin = db_session.query(User).filter(User.username == "admin").one()

    r = _update(client, admin.id, username="admin", business_ids=bids, **data)

    assert r.status_code == 400
    db_session.refresh(admin)
    assert (admin.is_active, admin.role) == (True, "admin")


def test_create_with_unchecked_active_box_creates_inactive_user(client, db_session):
    _, bids = _seed(client, db_session)

    r = client.post("/ui/users/create", headers=CSRF,
                    data={"username": "nuevo", "password": "x", "role": "owner", "business_ids": bids})

    assert r.status_code == 200, r.text
    assert db_session.query(User).filter(User.username == "nuevo").one().is_active is False
