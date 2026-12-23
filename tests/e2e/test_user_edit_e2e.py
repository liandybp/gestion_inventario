from __future__ import annotations

import pytest

pytest.importorskip("playwright")
pytest.importorskip("pytest_playwright")

from playwright.sync_api import Page, expect

pytestmark = pytest.mark.e2e


def _login(page: Page, base_url: str) -> None:
    page.goto(f"{base_url}/ui/login")
    page.fill('input[name="username"]', "admin")
    page.fill('input[name="password"]', "admin")
    page.click('button[type="submit"]')
    page.wait_for_url(f"{base_url}/ui/dashboard**")
    page.wait_for_function("typeof window.htmx !== 'undefined' && typeof window.htmx.trigger === 'function'")
    page.locator("#tab-content > *").first.wait_for()


def _open_owner_edit_form(page: Page) -> None:
    page.click("#tab-users")
    row = page.locator("#tab-content tr", has=page.get_by_text("owner", exact=True))
    row.locator('button[title="Editar usuario"]').click()
    expect(page.locator("#user-edit-modal")).to_be_visible()


def test_add_business_without_renaming(page: Page, live_server: str) -> None:
    _login(page, live_server)
    _open_owner_edit_form(page)
    boxes = page.locator('#user-edit-modal input[name="business_ids"]')
    total = boxes.count()
    assert total >= 2
    for i in range(total):
        boxes.nth(i).check()

    page.get_by_role("button", name="Guardar Cambios").click()

    expect(page.locator("#tab-content")).to_contain_text("Usuario actualizado")
    expect(page.locator("#user-edit-modal")).to_have_count(0)
    _open_owner_edit_form(page)
    expect(page.locator('#user-edit-modal input[name="business_ids"]:checked')).to_have_count(total)


def test_save_error_is_visible_in_the_modal(page: Page, live_server: str) -> None:
    _login(page, live_server)
    _open_owner_edit_form(page)
    page.fill("#edit-username", "operator")

    page.get_by_role("button", name="Guardar Cambios").click()

    # En la ventana abierta, no en una segunda copia tapada dentro de #tab-content.
    expect(page.locator("#modal-container .message.error")).to_contain_text("ya existe")
    expect(page.locator("#user-edit-modal")).to_have_count(1)

    # La ventana sustituida sigue funcionando: se corrige el nombre y se guarda.
    page.locator('#user-edit-modal input[name="business_ids"]').first.check()
    page.fill("#edit-username", "owner")
    page.get_by_role("button", name="Guardar Cambios").click()
    expect(page.locator("#tab-content")).to_contain_text("Usuario actualizado")
    expect(page.locator("#user-edit-modal")).to_have_count(0)
