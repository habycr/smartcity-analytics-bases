"""Recorrido Chromium conectado: capturas y aserciones reales, sin alterar Fabio."""
import argparse
import json
from pathlib import Path
import re
from urllib.parse import urlparse
from playwright.sync_api import sync_playwright, expect


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--url',default='http://127.0.0.1:8501');p.add_argument('--browser',default='/usr/bin/google-chrome');p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    a.salida.mkdir(parents=True,exist_ok=False);cases=[];errors=[];external=set();origin=urlparse(a.url).netloc;page=None
    expect.set_options(timeout=60_000)
    def save():
        (a.salida/'resultados.json').write_text(json.dumps(dict(casos=cases,errores_javascript=errors,peticiones_externas_bloqueadas=sorted(external)),indent=2,ensure_ascii=False))
    def case(name,fn):
        try:detail=fn();cases.append(dict(caso=name,estado='PASS',detalle=detail))
        except Exception as e:
            cases.append(dict(caso=name,estado='FAIL',error=repr(e)))
            if page is not None:
                try:page.screenshot(path=a.salida/('fallo-'+name.replace('/','-')+'.png'),full_page=True)
                except Exception:pass
        save();print(cases[-1]['estado'],name,flush=True)
    with sync_playwright() as pw:
        browser=pw.chromium.launch(executable_path=a.browser,headless=True,args=['--disable-dev-shm-usage','--use-angle=swiftshader','--enable-unsafe-swiftshader'])
        try:
            page=browser.new_page(viewport=dict(width=1440,height=1080));page.set_default_timeout(180_000)
            page.on('pageerror',lambda e:errors.append(str(e)))
            def local(route):
                u=urlparse(route.request.url)
                if u.netloc==origin or u.scheme in ('data','blob'):route.continue_()
                else:external.add(u.netloc+u.path);route.abort()
            page.route('**/*',local)
            def ready():expect(page.get_by_test_id('stStatusWidget')).not_to_be_visible(timeout=180_000)
            def shot(name):page.screenshot(path=a.salida/(name+'.png'),animations='disabled',full_page=True)
            def home():
                response=page.goto(a.url,wait_until='domcontentloaded');assert response and response.ok
                expect(page.get_by_role('heading',name='Inteligencia urbana')).to_be_visible()
                expect(page.locator('.sc-kpi')).to_have_count(4,timeout=180_000)
                ready()
                expect(page.get_by_test_id('stPlotlyChart').first).to_be_visible()
                assert page.get_by_test_id('stPlotlyChart').count()>=3
                assert not page.get_by_test_id('stException').count()
                shot('resumen-epa-real');return dict(tarjetas=4,graficos=page.get_by_test_id('stPlotlyChart').count())
            case('portada_conectada_EPA_NOAA',home)
            for width in (1280,1440,1920):
                def layout(width=width):
                    page.set_viewport_size(dict(width=width,height=1080))
                    # Plotly ajusta su tamaño por ResizeObserver después del viewport.
                    # Esperar el resultado de layout mantiene el mismo límite de 2px.
                    page.wait_for_function("""() => {
                        const main=document.querySelector('[data-testid=stMain]');
                        const cards=[...document.querySelectorAll('.sc-kpi')];
                        return main && main.scrollWidth<=main.clientWidth+2 &&
                            cards.length===4 && cards.every(n=>n.scrollWidth<=n.clientWidth+2);
                    }""",timeout=30_000)
                    main=page.get_by_test_id('stMain')
                    dimensions=main.evaluate('(n)=>({contenido:n.scrollWidth,visible:n.clientWidth})')
                    shot('ancho-'+str(width));return dict(ancho=width,sin_desbordamiento=True,medidas=dimensions)
                case('ancho/'+str(width),layout)
            page.set_viewport_size(dict(width=1440,height=1080))
            def mapcheck():
                page.get_by_role('heading',name='Mapa de observaciones').scroll_into_view_if_needed()
                canvas=page.locator('canvas:visible').last;expect(canvas).to_be_visible();assert canvas.evaluate('(c)=>c.width>0&&c.height>0')
                shot('mapa-real');page.get_by_text('Calor',exact=True).click();expect(page.locator('canvas:visible').last).to_be_visible();shot('mapa-calor-real')
                return 'Canvas de mapa real y cambio de capa'
            case('mapa_real_y_capa',mapcheck)
            sidebar=page.get_by_test_id('stSidebar')
            def synthetic():
                nature=sidebar.get_by_role('combobox',name='Naturaleza',exact=True)
                nature.click();shot('selector-naturaleza')
                print('Opciones naturaleza:',page.get_by_role('option').all_inner_texts(),flush=True)
                # Interacción estándar por teclado; se comprueba el valor elegido.
                nature.press('Home');nature.press('ArrowDown');nature.press('ArrowDown');nature.press('Enter')
                expect(nature).to_have_value('Simulado')
                sidebar.get_by_role('button',name='Aplicar filtros').click()
                expect(page.locator('.sc-kpi-origin').first).to_contain_text('SIMULACION')
                assert not page.get_by_test_id('stException').count();shot('resumen-sintetico')
                return 'Filtro Simulado aplicado; procedencia SIMULACION visible'
            case('filtro_sintetico',synthetic)
            for domain in ('Movilidad','Ambiente','Energía','IoT'):
                def navigate(domain=domain):
                    sidebar.get_by_text(domain,exact=True).click();expect(page.get_by_role('heading',name=domain,exact=True)).to_be_visible();ready()
                    expect(page.get_by_test_id('stDataFrame').first).to_be_visible();assert not page.get_by_test_id('stException').count();shot('dominio-'+domain)
                    return dict(tablas=page.get_by_test_id('stDataFrame').count(),graficos=page.get_by_test_id('stPlotlyChart').count())
                case('dominio/'+domain,navigate)
            def hive():
                sidebar.get_by_text('Centro de consultas',exact=True).click();motor=page.get_by_role('combobox',name='Motor',exact=True);motor.click();motor.press('Home');motor.press('ArrowDown');motor.press('ArrowDown');motor.press('Enter');expect(motor).to_have_value('Hadoop / Hive');expect(page.get_by_role('combobox',name='Consulta',exact=True)).to_have_value(re.compile(r'^H01 ·'));ready()
                page.get_by_role('button',name='Ejecutar consulta').click()
                expect(page.get_by_text('Conectado · Hadoop / Hive · Disponible',exact=False)).to_be_visible();expect(page.get_by_test_id('stDataFrame').first).to_be_visible();shot('hive-h01-conectado')
                return 'H01 real en navegador, filtro sintético'
            case('consulta_H01_HiveServer2',hive)
            def spark():
                sidebar.get_by_text('Analítica Spark',exact=True).click();expect(page.get_by_role('heading',name='Analítica Spark',exact=True)).to_be_visible();ready();expect(page.get_by_role('combobox',name='Consulta',exact=True)).to_have_count(1);query=page.get_by_role('combobox',name='Consulta',exact=True);query.click();query.press('Home');query.press('ArrowDown');query.press('Enter');expect(query).to_have_value(re.compile(r'^S02 ·'));expect(page.get_by_text('Eventos únicos por zona y coordenadas disponibles.',exact=True)).to_be_visible();ready();page.get_by_role('button',name='Ejecutar consulta').click()
                expect(page.get_by_text('Run s02-final · Snapshot edward_s2_final_ubuntu_v1',exact=False)).to_be_visible();expect(page.get_by_test_id('stDataFrame').first).to_be_visible();shot('spark-s02-conectado')
                return 'Publicación real S02 y snapshot Ubuntu identificados'
            case('consulta_S02_publicada',spark)
            case('sin_errores_javascript',lambda: 'Sin errores' if not errors else (_ for _ in ()).throw(AssertionError(errors)))
        finally:browser.close();save()
    return int(bool(errors) or any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
