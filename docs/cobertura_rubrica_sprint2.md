# Cobertura de rúbrica — auditoría de Javier, 30/11/2026

> Actualización del 02/12/2026: esta auditoría del 30/11 se conserva como historial. La matriz vigente del enunciado oficial, con 12 criterios, está en [cobertura del cierre integral](cobertura_rubrica_cierre_integral.md); los resultados actuales están en el informe de cierre.

Se inspeccionaron enunciado oficial y división locales. El PDF de rúbrica
`Rubrica_SmartCity_Analytics_CE3101_261130_023234.pdf` no se encontró en las
rutas inspeccionadas: esta matriz usa **los siete criterios transcritos por
el usuario**, sin porcentajes ni nota estimada. No confundirlos con los doce
criterios/puntos de la rúbrica anterior del enunciado p. 28.

El enunciado p. 16 incluye S10 dashboard/reporte; la nueva rúbrica transcrita
enumera nueve consultas. La división asigna S10 a Fabio. Se mantiene como
reporte de integración del enunciado, sin añadir una décima consulta a esa
enumeración de la nueva rúbrica ni atribuirla a Javier.

Estados: VERIFICADO exige ejecución/evidencia revisada; IMPLEMENTADO_NO_INTEGRADO
significa código presente sin consumo integrado; BLOQUEADO identifica un recurso
ausente; PENDIENTE, evidencia insuficiente. Ningún criterio global queda
aprobado por inferencia a partir de las seis consultas de Javier.

## Comandos de referencia

Preparar `python`/JAVA_HOME con [benchmarks/README.md](../benchmarks/README.md).
Los comandos se ejecutan desde la raíz. Estas referencias son abreviaturas
para mantener legibles las tablas, no scripts ocultos:

- **T**: `python -m unittest discover -s spark/pruebas -p 'test_*.py' -v`.
- **B**: `SMARTCITY_BENCH_TEST_DB=smartcity_bench_test_defensa MONGO_URI=mongodb://127.0.0.1:27017 python -m unittest discover -s benchmarks/pruebas -p 'test_*.py' -v`.
- **E**: seis comandos `python -m spark.exportar` de [integracion_fabio_spark.md](integracion_fabio_spark.md), con IDs nuevos.
- **J3**: extracción, runners y comparador de [benchmarks/README.md](../benchmarks/README.md).
- **D**: comandos de esquema/plan/SQL en [defensa_sprint2_javier.md](defensa_sprint2_javier.md).

Evidencia de ejecución y cantidades finales:
[RESULTADOS_INTEGRACION_SPRINT2.md](RESULTADOS_INTEGRACION_SPRINT2.md),
[RESULTADOS_J3.md](../benchmarks/RESULTADOS_J3.md),
[RESULTADOS_J4.md](../spark/pruebas/RESULTADOS_J4.md).

## Criterio 1 — Comparación tecnológica

Estado global: **IMPLEMENTADO_NO_INTEGRADO**. Comparación cualitativa de cuatro
tecnologías y mediciones reales de dos; faltan dos aportes experimentales.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Matriz comparativa de cuatro tecnologías | Javier, aportes Fabio/Dylan | Modelo, estructura, volumen, procesamiento y límites de cuatro sistemas | comparacion_tecnologica.md | revisar matriz y B | matriz revisada con cuatro columnas tecnológicas y contrato validable | VERIFICADO | revisión de equipo | documento no equivale a cuatro motores medidos | aprobar aportes |
| Justificación por estructura, volumen y procesamiento | Javier | Relacionar catálogo/documentos/archivos/analítica con operación | comparacion_tecnologica.md | D, J3 | justificación y volumen/planes reales de dos motores | VERIFICADO | caso de uso final | extrapolar local a clúster | validar decisiones con equipo |
| Comparación experimental y conclusiones | Javier; PG Fabio; Hive Dylan | Misma población/filtros/resultados, tres repeticiones | benchmarks/ | J3, B | 12 Spark + 6 Mongo, dos casos equivalentes; n=3 por variante | IMPLEMENTADO_NO_INTEGRADO | PG/Hive y acceso PG | costes de pipeline distintos; cachés no controladas | aportar dos motores y revisar alcance temporal |

## Criterio 2 — Dashboard integrado

Estado global: **PENDIENTE**. No se localizó app/ ni interfaz ejecutable en esta
rama. La exportación J4 no acredita consumo ni conectividad del dashboard.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Conexión y consulta de cuatro tecnologías | Fabio | Cuatro adaptadores con consultas reales | app/ pendiente | demostrar selector con cuatro motores | no existe interfaz en esta rama | PENDIENTE | servicios, rutas, credenciales privadas | confundir archivos exportados con cuatro conexiones | integrar y ejecutar |
| KPIs de movilidad | Fabio/Edward | Variables y fórmulas de movilidad | fuentes/app pendientes | mostrar KPI con procedencia | sin datos comprobados de movilidad | PENDIENTE | fuente/campos | fabricar tráfico desde PM | obtener datos y fórmulas |
| KPIs de ambiente | Fabio/Edward | KPIs con variables efectivamente presentes | app/ pendiente; PM en Mongo | mostrar fórmula y origen | PM2.5/PM10 disponibles; no KPI de UI comprobado | PENDIENTE | adaptador y fórmula | atribuir CO₂/temperatura a PM | integrar solo variables acreditadas |
| KPIs de energía | Fabio/Edward | Consumo/picos según datos | fuentes/app pendientes | mostrar KPI con unidad | sin energía comprobada | PENDIENTE | fuente/campos | valores ficticios sin etiqueta | obtener datos |
| KPIs de IoT | Fabio/Edward | Sensores/actividad según definición | app/ pendiente | mostrar KPI y población | S01 disponible; falta KPI integrado | PENDIENTE | catálogo y adaptación | conteos de lecturas no son sensores instalados | acordar definición |
| Visualizaciones, incluido al menos un resultado Spark | Fabio/Javier | Gráfico de salida COMPLETADO | spark/publicacion.py, contrato_salidas_spark.md | E | exportación y relectura probadas; sin gráfico UI | PENDIENTE | Fabio | consumir resultado obsoleto o perder dimensiones | conectar gráfico y mostrar run_id |
| Filtros | Fabio | UI que filtra/recalcula correctamente | integracion_fabio_spark.md | cambiar selección y demostrar recálculo | filtros analíticos probados; UI ausente | PENDIENTE | adaptador | filtrar una media no equivale a recalcularla | probar controles |
| Tabla de detalle | Fabio | Tabla paginada de resultados | app/ pendiente | mostrar/paginar S07 | archivos tipados disponibles, sin tabla | PENDIENTE | paginación | cargar millones en navegador | implementar consumo |
| Mapa según los datos | Fabio/Edward | Coordenadas y eventos/zona reales | S02/app pendientes | mostrar mapa y procedencia | catálogo histórico; sin mapa ejecutado | PENDIENTE | S02, coordenadas | inventar ubicaciones o confundir sensor/zona | validar y visualizar |

## Criterio 3 — PostgreSQL

Estado global: **BLOQUEADO** para validación en vivo. Servicio TCP responde;
psql rechaza el rol local javier. No se infiere el estado actual de Azure desde
el reporte histórico. No se modificaron módulos PostgreSQL.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Modelo en tercera forma normal | Fabio, catálogo Dylan | Modelo y restricciones consistentes | postgres/01_schema.sql, postgres/README.md | explicar dependencias y ejecutar verificar_esquema.sql en BD autorizada | DDL/justificación revisados; conexión actual sin rol | IMPLEMENTADO_NO_INTEGRADO | acceso/catálogo | aceptar 3FN por existencia de archivos | verificar modelo desplegado |
| CTE | Fabio | Consulta con WITH ejecutada | postgres/consultas/Q08.sql | psql -w -d BASE -f postgres/consultas/Q08.sql | WITH cobertura inspeccionado; no ejecutado ahora | BLOQUEADO | rol/BD autorizados | declarar PASS histórico como actual | Fabio ejecuta y aporta resultado |
| Funciones de ventana | Fabio | DENSE_RANK/AVG OVER ejecutados | postgres/consultas/Q08.sql, Q09.sql | psql -w -d BASE -f postgres/consultas/Q09.sql | SQL inspeccionado; acceso bloqueado | BLOQUEADO | rol/BD | resultado puede variar por población | ejecutar con snapshot acordado |

## Criterio 4 — Hadoop/HDFS

Estado global: **BLOQUEADO**. Dylan conserva infraestructura y consultas. No
hay hdfs/hive disponibles ni evidencia de su despliegue en esta rama.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Instalación y configuración en al menos dos nodos | Dylan | Namenode/datanodes y configuración revisable | hadoop/infra pendientes | hdfs dfsadmin -report | sin herramienta o reporte local | BLOQUEADO | despliegue Dylan | local[2] no son dos nodos HDFS | aportar dos nodos y reporte |
| Directorios y almacenamiento | Dylan | Rutas raw/curated/analytics y archivos | hadoop/ pendiente | hdfs dfs -ls /smartcity | sin evidencia actual | BLOQUEADO | HDFS | rutas propuestas no prueban existencia | ejecutar y registrar |
| hdfs dfs -mkdir, -put, -ls, -cat, -get, -rm | Dylan | Demostración de los seis comandos sobre archivos de prueba propios | guía Hadoop pendiente | ejecutar cada comando en espacio de demostración aislado | ninguno ejecutado por esta tarea | BLOQUEADO | cluster/permisos | rm sobre datos ajenos | Dylan prepara evidencia segura |
| Cinco consultas Hadoop sobre sensores, mediciones, temperatura, eventos por zona y comportamiento temporal | Dylan/Edward | Cinco consultas del motor Hive/MapReduce y resultados | Hive/Hadoop pendientes | ejecutar H01–H05 con motor/versiones declarados | no hay consultas ejecutables en esta rama | BLOQUEADO | motor, datos, temperatura | sustituir consulta por transferencia o inventar temperatura | entregar consultas y fuentes |

## Criterio 5 — Spark: DataFrames y SQL

Estado global: **IMPLEMENTADO_NO_INTEGRADO**. Las seis consultas de Javier están
comprobadas; faltan S02/S05/S08 y despliegue/consumo conjunto. S10 es el reporte
del enunciado/división, responsabilidad Fabio, sin añadirla a las nueve filas.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Sensores que generan más información | Javier | S01 COUNT(*) con desempate | spark/consultas/S01.py | E S01, T | 3/3/2 fixture; 129 sensores en volumen | VERIFICADO | curated final | lecturas no equivalen a bytes | integrar con Fabio |
| Distribución geográfica de eventos | Edward | S02 sobre eventos/zonas | S02 pendiente | Edward entrega comando | sin módulo/evidencia | PENDIENTE | eventos/coordenadas | reutilizar lecturas como eventos | Edward implementa |
| Evolución temporal de indicadores urbanos | Javier | S03 períodos UTC y dimensiones | S03.py | E S03, T | 13 grupos fixture; 39.644 grupos en volumen | VERIFICADO | variables reales adicionales | hueco no es cero | integrar |
| Correlación entre variables | Javier | S04 pares de medias, Pearson y estados | S04.py | E S04, T | r=1, seis pares fixture; constantes/ausencias probadas | VERIFICADO | cobertura y unidades | inferir causalidad | revisar interpretación real |
| Ranking de zonas con mayor actividad | Fabio | S05 | S05 pendiente | Fabio entrega comando | sin módulo/evidencia | PENDIENTE | definición actividad | confundir conteo de sensores con actividad | Fabio implementa |
| Tendencias por período | Javier | S06 lag/media móvil por serie | S06.py | E S06, T | media móvil 2 en enero fixture; huecos probados | VERIFICADO | cobertura real | llamarlo predicción validada | integrar |
| Detección de anomalías | Javier | S07 Z-score interno y estado | S07.py | E S07, T | un candidato entre once del grupo artificial | VERIFICADO | calidad/contexto | anomalía estadística no es incidente ambiental | revisar con Edward |
| Agrupamiento por categorías | Edward | S08 | S08 pendiente | Edward entrega comando | sin módulo/evidencia | PENDIENTE | categorías/catálogo | inventar categorías | Edward implementa |
| Comparación histórica entre años | Javier | S09 celdas homólogas y cobertura | S09.py | E S09, T | 2 frente a 4, 100%, soporte 3/744 artificial | VERIFICADO | dos años reales suficientes | pocas horas 2026 no son año representativo | recibir datos y ejecutar real |
| Joins | Javier | Pares/catálogos internos sin multiplicación | S04.py, S09.py | T S04/S09, D plan | pruebas de duplicados/pares y planes inspeccionados | VERIFICADO | claves estables | many-to-many | revisar curated |
| Filtros | Javier | AND, UTC [desde,hasta), zona/naturaleza | seis consultas | T, B | límites, offsets, reales/sintéticos, vacíos | VERIFICADO | contrato | nulos fuera del filtro no se reparan | conservar semántica |
| Agrupaciones | Javier | groupBy por claves analíticas | S01/S03/S04/S09 | T, J3 | conteos y dimensiones comprobados | VERIFICADO | unidades | mezcla de series | consumir dimensiones |
| Agregaciones | Javier | COUNT/AVG/MIN/MAX/corr/stddev | consultas/ | T, B | valores conocidos y equivalencia Mongo | VERIFICADO | precisión | redondeo entre motores | comprobar huellas |
| Ordenamientos | Javier | Desempates explícitos | consultas/ | T, B | orden S01 y estabilidad con particiones | VERIFICADO | orden en consumidor | archivos no garantizan orden global | ordenar al consumir |
| Consultas temporales | Javier | date_trunc, lag, años/celdas | S03/S06/S09 | T, E | UTC, cambios de período, bisiesto y huecos | VERIFICADO | cobertura | confundir hora local/UTC | conservar UTC |
| Spark SQL | Javier | SQL ejecutable equivalente a API | benchmarks/semantica.py | B, D | SQL diario contrastado contra DataFrames sobre fixture | VERIFICADO | motor Spark | afirmar SQL millonario sin haberlo medido | SQL de volumen si se requiere |
| DataFrame API | Javier | Seis funciones analíticas | spark/consultas/ | T, E, J3 | ejecución PySpark real, sin pandas | VERIFICADO | Spark compatible | listas Python como falso procesamiento | mantener ejecución distribuida |
| Funciones de ventana | Javier | lag/media/stddev por partición | S04/S06/S07 | T, E | casos constantes, huecos y Z conocidos | VERIFICADO | claves/orden | shuffles/cobertura | medir snapshot final |
| Análisis temporal, correlacional y de anomalías | Javier | Interpretaciones con soporte/estados | analisis_spark.md y seis módulos | T, E | fórmulas y valores comprobados | VERIFICADO | validación de dominio | exceder inferencia disponible | discutir límites en defensa |

## Criterios 6 y 7

Estado global de ambos: **PENDIENTE**. El contrato de consumo y el guion
técnico no sustituyen una interfaz ni una defensa oral ejecutada.

| Requisito literal | Responsable | Implementación esperada | Archivo/módulo | Demostración | Evidencia | Estado | Dependencias | Riesgo | Acción pendiente |
|---|---|---|---|---|---|---|---|---|---|
| Interfaz: navegación y funcionamiento | Fabio | UI funcional | app/ pendiente | recorrer UI | no disponible en esta rama | PENDIENTE | dashboard | código analítico no acredita navegación | integrar |
| Interfaz: gráficos y presentación de resultados | Fabio | Gráficos con unidades y origen | app/ pendiente; contrato J4 | E y abrir gráfico | J4 verificado; UI ausente | PENDIENTE | adaptador | perder null/cobertura | consumir manifiestos |
| Interfaz: filtros y actualización | Fabio | Recálculo y nueva ejecución | app/ pendiente | cambiar filtro y run_id | API/contrato listos; UI sin evidencia | PENDIENTE | adaptador/curated | resultado obsoleto | probar actualización |
| Defensa: tiempo | Equipo/Javier | Exposición dentro del tiempo asignado | defensa_sprint2_javier.md | ensayo cronometrado | guía preparada; sin ensayo oral medido | PENDIENTE | tiempo oficial/equipo | exceder tiempo | ensayar |
| Defensa: preparación | Javier/equipo | Explicar arquitectura/métodos/evidencia | defensa_sprint2_javier.md | D, E, J3 | guía y comandos comprobados de Javier | IMPLEMENTADO_NO_INTEGRADO | ensayo/equipo | aprender solo su script | revisión cruzada |
| Defensa: preguntas | Equipo/Javier | Respuestas justificadas | defensa_sprint2_javier.md | preguntas técnicas del guion | respuestas documentadas; sin evaluación oral | PENDIENTE | preparación individual | prometer conclusiones no medidas | ensayar con equipo |

## Requisitos adicionales del enunciado comprobados por separado

| Requisito | Estado | Evidencia y límite | Responsable/acción |
|---|---|---|---|
| Dos fuentes independientes | PENDIENTE | EPA y DEMO no son dos fuentes reales; ZIP EPA distintos tampoco | Edward incorpora/homologa fuente adicional |
| Dataset mínimo 100 MB | VERIFICADO | JSONL experimental sin compresión 341.318.548 bytes; no tamaño lógico inferido de ZIP | Edward reproduce manifiesto curated final |
| ≥100.000 registros PostgreSQL | BLOQUEADO | reporte histórico de 500k no es consulta actual; rol local ausente | Fabio verifica conteo con acceso autorizado |
| ≥500.000 documentos MongoDB | VERIFICADO | integración 500.000 y colección demo1M 1.000.008, count_documents/barridos | conservar procedencia y separar DEMO |
| ≥1.000.000 procesados Spark | VERIFICADO | acciones/huellas/12 mediciones sobre 1.000.008 filas existentes; no suma de fixtures | Javier repite con curated acordado |
| S10 dashboard/reporte del enunciado | PENDIENTE | J4 exporta seis salidas, no reporte consolidado ni UI | Fabio integra |

VERIFICADO en volumen/algoritmo no certifica calidad ambiental, independencia
de fuentes, distribución multinodo ni que el proyecto completo cumpla la
rúbrica. No se ejecutaron comandos destructivos sobre infraestructura ajena.


Cierre actual: [informe A–N del 02/12/2026](informe_cierre_integral_20261202.md),
con evidencia EPA real, cuatro motores y pendientes expresos. El historial se conserva.
