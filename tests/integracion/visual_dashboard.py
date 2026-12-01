"""Recorrido visual de Streamlit con Playwright y un Chromium local."""

import argparse
from pathlib import Path
from time import perf_counter
from urllib.parse import urlparse

from playwright.sync_api import expect, sync_playwright


def verify(url, browser_path, output, expect_spark, live):
    host = urlparse(url).netloc
    output.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            executable_path=browser_path, headless=True,
            args=["--disable-dev-shm-usage", "--use-angle=swiftshader", "--enable-unsafe-swiftshader"],
        )
        page = browser.new_page(viewport={"width": 1440, "height": 1080}, device_scale_factor=1)
        errors = []
        console_errors = []
        external = set()
        page.on("pageerror", lambda failure: errors.append(str(failure)))
        page.on("console", lambda message: console_errors.append(message.text) if message.type == "error" else None)

        def local_only(route):
            address = urlparse(route.request.url)
            if address.netloc == host or address.scheme in {"data", "blob"}:
                route.continue_()
            else:
                external.add(f"{address.netloc}{address.path}")
                route.abort()

        page.route("**/*", local_only)
        started = perf_counter()
        response = page.goto(url, wait_until="domcontentloaded")
        assert response and response.ok, "Streamlit no devolvió una respuesta HTTP satisfactoria"
        heading = page.get_by_role("heading", name="Inteligencia urbana")
        expect(heading).to_be_visible(timeout=30_000)
        expect(page.locator(".sc-kpi")).to_have_count(4)
        expect(page.get_by_test_id("stPlotlyChart")).to_have_count(4 if expect_spark else 3)
        print(f"Portada inicial hasta los gráficos: {perf_counter() - started:.3f} s", flush=True)

        for width in (1280, 1440, 1920):
            page.set_viewport_size({"width": width, "height": 1080})
            main = page.get_by_test_id("stMain")
            expect(heading).to_be_in_viewport()
            assert main.evaluate("(node) => node.scrollWidth <= node.clientWidth + 2")
            for card in page.locator(".sc-kpi").all():
                assert card.evaluate("(node) => node.scrollWidth <= node.clientWidth + 2")
            page.screenshot(path=output / f"resumen-{width}.png", animations="disabled")
            print(f"Resumen {width}px: 4 tarjetas, gráficos y ancho verificados", flush=True)

        page.set_viewport_size({"width": 1440, "height": 1080})
        map_heading = page.get_by_role("heading", name="Mapa de observaciones")
        map_heading.scroll_into_view_if_needed()
        map_canvas = page.locator("canvas").filter(visible=True).last
        expect(map_canvas).to_be_visible()
        assert map_canvas.evaluate("(canvas) => canvas.width > 0 && canvas.height > 0")
        page.screenshot(path=output / "mapa.png", animations="disabled")
        page.get_by_text("Calor", exact=True).click()
        expect(page.locator("canvas").filter(visible=True).last).to_be_visible()

        sidebar = page.get_by_test_id("stSidebar")
        zone = sidebar.get_by_test_id("stSelectbox").filter(has_text="Zona").get_by_role("combobox")
        zone.click()
        page.get_by_role("option", name="Norte", exact=True).click()
        sidebar.get_by_role("button", name="Aplicar filtros").click()
        expect(page.locator(".sc-kpi").last).to_contain_text("4 sensores")
        sidebar.get_by_role("button", name="Limpiar filtros").click()
        expect(page.locator(".sc-kpi").last).to_contain_text("16 sensores")
        expect(sidebar.get_by_role("combobox", name="Zona")).to_have_value("Cualquiera")
        print("Mapa, cambio de capa y aplicación/limpieza de filtros: verificados", flush=True)

        sidebar.get_by_text("Centro de consultas", exact=True).click()
        expect(page.get_by_role("heading", name="Centro de consultas")).to_be_visible()
        page.get_by_role("button", name="Ejecutar consulta").click()
        expect(page.get_by_text("Demo · PostgreSQL · Disponible", exact=False)).to_be_visible()
        search = page.get_by_role("textbox", name="Buscar en la tabla")
        search.fill("Ambiente")
        search.press("Enter")
        expect(page.get_by_text("1 de 3 filas en esta página.", exact=True)).to_be_visible()
        page.screenshot(path=output / "consultas.png", animations="disabled")
        sidebar.get_by_text("Estado del sistema", exact=True).click()
        page.get_by_role("button", name="Comprobar motores").click()
        expect(page.get_by_text("Disponibilidad parcial.", exact=False)).to_be_visible()
        page.screenshot(path=output / "estado.png", animations="disabled")
        print("Consulta, búsqueda y estado degradado: verificados", flush=True)
        assert not external, sorted(external)
        assert not errors, errors
        assert not console_errors, console_errors
        if live:
            sidebar.get_by_text("Analítica Spark", exact=True).click()
            page.get_by_role("combobox", name="Consulta").click()
            page.get_by_role("option", name="S05 · Ranking de zonas").click()
            expect(page.get_by_role("checkbox", name="Perfil horario de movilidad")).to_be_visible()
            choice = page.get_by_role("checkbox", name="Recalcular con Spark")
            choice.press("Space")
            expect(choice).to_be_checked()
            page.get_by_role("button", name="Ejecutar consulta").click()
            result = page.get_by_text("Demo · Apache Spark ·", exact=False)
            expect(result).to_be_visible(timeout=125_000)
            expect(result).to_contain_text("Disponible")
            expect(page.get_by_text("Cálculo Spark bajo demanda")).to_be_visible()
            result.scroll_into_view_if_needed()
            page.screenshot(path=output / "spark-s05.png", animations="disabled")
            print("Cálculo Spark S05 bajo demanda: verificado", flush=True)
        assert not errors, errors
        assert not external, sorted(external)
        assert not console_errors, console_errors
        browser.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8501")
    parser.add_argument("--browser", default="/opt/brave.com/brave/brave")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--spark", action="store_true")
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    verify(args.url, args.browser, args.output, args.spark, args.live)
