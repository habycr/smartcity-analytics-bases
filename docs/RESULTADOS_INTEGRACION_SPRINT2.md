# Informe de integración de Javier — J3/J4 y rúbrica

> Actualización del 02/12/2026: el contenido siguiente documenta J3/J4 del 30/11 y sus limitaciones de entonces. La integración Ubuntu de Edward, PostgreSQL privado EPA, HDFS/Hive y dashboard se documenta por separado en el informe de cierre integral; no se reescriben cifras históricas.

Fecha: 30/11/2026, America/Costa_Rica; ejecuciones registradas en UTC.
Este informe distingue componentes verificados de integración global pendiente.

## A. Estado inicial

La sesión abrió `feature/sprint1-mongo-consultas`, HEAD
`dc5d89194a6df87157b2af77c28ba5a54d857161`, con árbol y staging limpios.
Se revisó y seleccionó la rama obligatoria existente
`feature/sprint2-spark-consultas`, partida efectiva
`8a501db1b01c665dfe90c295f834c5ce2e991bbd`. Fetch origin confirmó ese mismo HEAD
remoto y development `8dfeb24df72f3f934b2afa76fe38ac37748b0fce`. No se integró
development ni se hizo merge/rebase/pull. No se encontraron AGENTS.md aplicables.

Ya existían seis consultas y 122 pruebas; se ejecutaron antes de modificar:
**122 / 181.689 s / OK / exit0**. No había archivos ajenos sin seguimiento en
el estado inicial inspeccionado. No se borraron, restauraron ni incorporaron
imágenes históricas ni se utilizó el worktree de defensa. No se hizo stash,
reset, clean ni modificación de identidad Git.

Contratos encontrados: docs/contrato_mongo.md, docs/postgres/contrato_datos.md
y propuesta curated en spark/README.md y spark/contrato.py. No existe
docs/contrato_sprint2.md. Se revisaron carga/índices/consultas Mongo, esquema
y consultas PG, código/pruebas de las seis consultas, entrada/CLI y dependencias.

## B. Auditoría de entorno y fuentes normativas

Tabla completa y salidas de auditoría:
[RESULTADOS_J3.md](../benchmarks/RESULTADOS_J3.md).

| Recurso | Resultado comprobado | Límite |
|---|---|---|
| Spark | 4.0.1/Python3.12.3/Temurin17.0.21+9, acciones reales local[2] | un equipo; sin clúster multinodo |
| MongoDB | 8.0.34 local, ping/listado/tipos/índices/conteos/aggregates | no se alteraron bases reales |
| PostgreSQL | TCP acepta, psql falla: rol javier no existe | bases/tablas actuales no verificadas; no se usaron credenciales ajenas |
| HDFS/Hive | herramientas y módulos no localizados | dos nodos/cinco consultas pendientes Dylan |
| Curated Edward | no disponible | extracción experimental no es ETL aprobado |
| Fuentes | EPA AQS 2025 y DEMO sintético en colección medida | DEMO no acredita segunda fuente independiente |
| Volumen | JSONL 341.318.548 bytes sin compresión; 1.000.008 filas | PG actual y dataset final integrado sin demostrar |

Recursos: Ubuntu24.04.2 x86_64, ocho CPU lógicas, aproximadamente15GiB RAM;
CPU/modelo/memoria disponibles exactos en métricas. Se reconstruyó entorno
temporal privado; no hubo instalación global ni se arrancaron contenedores.
Las dependencias J3 están fijadas en benchmarks/requirements.txt e incluyen
las Spark; requirements.txt de sprint1 y su entorno no se modificaron.

Se abrieron el enunciado de 28 páginas y Division_Sprint2_SmartCity.pdf de11
páginas. La rúbrica PDF nombrada no estaba en las rutas inspeccionadas; se
usó la transcripción del usuario. El enunciado confirma dos fuentes,100MB y
los mínimos100kPG/500kMongo/1mSpark. Discrepancias: enunciado enumera S10 y
la nueva rúbrica transcrita nueve consultas; la división asigna S10 a Fabio.
La rúbrica anterior del propio enunciado tiene puntos, pero no se trasladan
a la nueva transcripción ni se estima nota. Prima el enunciado para S10.

## C. J3 — experimento y validez

Código real bajo benchmarks/: adaptador Mongo solo lectura, extracción
experimental por cursor, normalización exacta, huellas de población/resultados,
operaciones Spark DataFrame/SQL y Mongo equivalentes, runners de tres
repeticiones, contrato de métricas y comparador. Las consultas históricas Mongo
no se tocaron. Las pruebas Mongo solo crean y eliminan su colección aleatoria
propia con base `smartcity_bench_test_*` explícita; nunca dropDatabase.

Casos: COUNT(*) por sensor con desempate; agregado diario UTC por zona/tipo/
variable/unidad/fuente/naturaleza, COUNT/AVG/MIN/MAX. No se comparó recuperación
de documentos con agregación ni poblaciones distintas. Las huellas incluyen
duplicados; no corrigen nulos, valores, revisiones ni unidades. Promedios
Mongo Decimal128 normalizados HALF_UP escala10 y comprobados contra Spark.

Snapshot `mongo-demo1m-20261130`, SHA-256
`48a7378ee92523a41b1ba21e7e91210161f3b9794e6face8662a193eb67d30f9`.
Origen smartcity_demo_1M.lecturas: 1.000.000 filas etiquetadas EPA/false/pm25 y
ocho DEMO/true; no se verificó cada observación contra el ZIP original. No hubo
claves de observación real repetidas en el barrido auditado. No se generó un
millón ficticio ni se amplificaron conteos sumando relecturas.

Doce mediciones Spark y seis Mongo, todas completadas, dos casos EQUIVALENTE.
Resultados:129 sensores y39.644 grupos diarios. La población se procesó con
acciones/materializaciones completas, no solo transformaciones o show.
Hay snapshots/manifiestos/planes y cada repetición versionados en
benchmarks/resultados/j3-20261130; los341MB de datos quedan fuera de Git.

| Caso | Spark base mediana total s | Spark shuffle2 mediana total s | Mongo mediana total s |
|---|---:|---:|---:|
| sensores | 9.330633 | 9.690346 | 0.293844 |
| diaria | 9.960877 | 10.012074 | 5.342760 |

Solo cambia shuffle8→2, AQE=false en ambas; ensayo previo verifica equivalencia,
orden de variantes alternado. No mejora la mediana total: no se impone como
optimización ganadora. n=3, cachés calientes/no controladas y recursos locales
limitan inferencia. Spark separa lectura+validación+caché, cálculo+materialización
y escritura. Mongo mide agregado/red/normalización/huella/escritura juntos y
deja fases individuales NULL. Las rutas/costes difieren: estos totales **no son
un speedup puro de motor**. No se borraron cachés globales ni cambiaron índices.

## D. Cuatro tecnologías

[Matriz](comparacion_tecnologica.md): modelo/estructura/procesamiento,
escalabilidad/distribución, índices/organización, costes, adecuación urbana,
ventajas/límites y evidencia. PG preserva catálogo e integridad; Mongo documentos;
HDFS almacenamiento distribuido con motor Hive; Spark analítica sobre archivos.
Los resultados experimentales PG/Hive siguen pendientes de Fabio/Dylan.
Sus aportes deben aprobar `benchmarks.contrato_resultados.validar_registro`
y compartir snapshot/filtros/huellas/casos. Transferencias HDFS no sustituyen
consultas Hive ni se mezclan con sus tiempos.

## E. J4 — publicación

Las seis consultas se exportan sin duplicar algoritmos. Parquet principal
conserva tipos; JSONL usa strings decimales exactos, timestamps UTC de seis
microsegundos y null explícito. Escritura distribuida, sin pandas/listas del
dataset. Cada run nuevo reserva carpeta propia; se rechaza sobrescritura.
Manifiestos EN_PROCESO/COMPLETADO/FALLIDO guardan consulta/motor/versiones,
snapshot_id, filtros/parámetros efectivos, esquema, conteo y rutas relativas.
El ID de snapshot es referencia del ejecutor, no certificación automática de
una entrada arbitraria. Contratos de entrada/salida son propuestas pendientes
de revisión conjunta, no acuerdos ya aprobados.

Contrato: [contrato_salidas_spark.md](contrato_salidas_spark.md).
Consumo y seis comandos: [integracion_fabio_spark.md](integracion_fabio_spark.md).
Ejemplo lector: `leer_publicacion(sesion, ruta_run, 'parquet'|'jsonl')`.
El lector valida conteos, esquema y representaciones antes de cast. Fabio debe
mantener unidades/fuente/naturaleza/cobertura/estados y mostrar origen Spark/run.
No se creó interfaz, conector ni almacenamiento final en BD.

Evidencia: [RESULTADOS_J4.md](../spark/pruebas/RESULTADOS_J4.md). Siete procesos
CLI exitosos (seis fixtures + S03 del millón), cuatro rechazos esperados exit2,
y relectura independiente de ambos formatos con valores comprobados. S03 real
sumó1.000.008 lecturas en39.644 grupos; de ellas1.000.000 etiquetadas reales.
Las pruebas prueban entrada JSONL y Parquet, contrato, consulta, salida tipada,
exportación, lectura y manifiesto. Curated real de Edward sigue ausente.

## F. Cobertura de rúbrica

Matriz literal/subcriterio/responsable/comando/evidencia/estado/riesgo/acción:
[cobertura_rubrica_sprint2.md](cobertura_rubrica_sprint2.md).

| Criterio | Estado global actual | Qué está acreditado / qué falta |
|---|---|---|
| Comparación tecnológica | IMPLEMENTADO_NO_INTEGRADO | matriz de cuatro, mediciones de dos; PG/Hive pendientes |
| Dashboard integrado | PENDIENTE | salidas disponibles; no UI ni cuatro adaptadores/KPIs/mapa demostrados |
| PostgreSQL | BLOQUEADO | DDL/CTE/ventanas inspeccionados; acceso actual rechazado |
| Hadoop/HDFS | BLOQUEADO | sin dos nodos/operaciones/cinco consultas comprobadas |
| Spark DataFrames y SQL | IMPLEMENTADO_NO_INTEGRADO | seis consultas Javier/API/SQL/operaciones verificadas; S02/S08 Edward y S05 Fabio pendientes |
| Interfaz analítica | PENDIENTE | no navegación/gráficos/controles demostrados |
| Defensa | PENDIENTE | guion técnico y demo ejecutada; sin ensayo oral/tiempo/evaluación |

Verificados separadamente: procesamiento Spark≥1m, Mongo≥500k y JSONL≥100MB.
Pendientes: dos fuentes independientes, PG actual≥100k, dominios de KPIs y
despliegue integrado. Un millón de PM no acredita movilidad/energía/temperatura.

## G. Pruebas y regresiones

Baseline122/181.689s OK. Regresión del componente J4:138/211.617s OK; adicional
benchmarks24/68.209s OK, ambos exit0, sin SKIP:162 métodos aprobados. Histórico
se conserva intacto. S01/S03/S04/S06/S07/S09 mantienen firmas, semántica, filtros
y valores; solo cli.py extrae parser/validación/despacho para compartirlos.
Contrato, entrada y seis módulos/pruebas/fixtures/evidencias originales no cambian.
La comparación SHA-256 de los129 archivos iniciales encontró126 idénticos y
solo las tres modificaciones autorizadas de CLI/README/análisis; cero eliminados.

Dos invocaciones auxiliares en /tmp fallaron por importación sin PYTHONPATH,
antes de ejecutar sus verificaciones. Se corrigió la invocación y ambas
terminaron exit0; no son PASS de los intentos originales. No hubo fallos
funcionales pendientes. Los rechazos CLI intencionales exit2 son casos
correctamente verificados, no regresiones.

La CLI histórica también se ejecutó con S01 predeterminada y --limite1:
mostró DEMO-SA=3 sin filas B/C, exit0; log /tmp/smartcity-native-cli-s01.log.
La demo literal del bloque Python de defensa se ejecutó y comprobó SQL/API,
planes, r=1 con6 pares y candidato100 con Z=3.015113445777938, umbral3.
Logs completos locales: /tmp/smartcity-defensa-demo-final.log y los listados
en evidencias J3/J4. Versionados: resúmenes/hash de logs y manifiestos, no datos
masivos. Advertencias PySpark: vector incubator, Hadoop nativo no disponible,
ResourceWarning de sockets; pip cache no escribible. No se ocultaron.

Comandos finales y dependencias privadas:

```bash
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
export PATH="/tmp/smartcity-spark-venv/bin:$PATH"
python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
MONGO_URI=mongodb://127.0.0.1:27017 SMARTCITY_BENCH_TEST_DB=smartcity_bench_test_defensa \
 python -m unittest discover -s benchmarks/pruebas -p 'test_*.py' -v
python -m compileall -q spark benchmarks
python -m spark.cli --help
python -m spark.exportar --help
python -m pip check
git diff --check
```

Última regresión Spark después de completar los tres bloques:
**138 tests / 195.564 s / OK / exit0 / 0 SKIP**;
`/tmp/smartcity-integracion-regresion-final.log`. Es una repetición de la misma
batería, no138 pruebas nuevas ni más observaciones de entrada.

## H. Cambios e integridad

Únicos archivos preexistentes modificados: spark/cli.py, spark/README.md,
docs/analisis_spark.md. Nuevos: benchmarks/ (código/protocolo/pruebas/evidencias),
docs/comparacion_tecnologica.md; publicacion.py/exportar.py, dos módulos de
pruebas y evidencias J4, contrato_salidas_spark.md/integracion_fabio_spark.md;
y los tres documentos C (este informe, cobertura y defensa). Ningún archivo
eliminado. No cambiaron mongo/, postgres/, datos/, contratos históricos ni
las seis consultas. Inventario exacto por commit:

```bash
git show --format=fuller --stat 6ab17d66944f9ef0b3356d2cadba428c42ea4414
git show --format=fuller --stat 53fb6d0e574f2e18653b8ed95b2df2fabc190850
git diff --name-status 8a501db1b01c665dfe90c295f834c5ce2e991bbd HEAD
```

## I. Commits locales

Autor legítimo sin cambios de configuración: Javier Hernández
<habycr123@gmail.com>. Rama obligatoria feature/sprint2-spark-consultas.

| Bloque | SHA completo / mensaje | Archivos y verificación previa |
|---|---|---|
| A | 6ab17d66944f9ef0b3356d2cadba428c42ea4414 — feat(benchmarks): agregar experimentos Spark MongoDB y comparacion tecnologica |41 archivos J3;24 pruebas, baseline122,18 mediciones y equivalencia real |
| B | 53fb6d0e574f2e18653b8ed95b2df2fabc190850 — feat(spark): publicar resultados analiticos reproducibles para dashboard |19 archivos J4;138 Spark +24 benchmarks,7 CLI/lecturas y4 rechazos |
| C | docs(sprint2): agregar cobertura de rubrica integracion y defensa Spark | solo tres documentos;138 Spark finales OK,24 benchmarks OK, demo y CLI verificadas; último SHA se entrega al usuario |

El SHA del commit que contiene este propio informe no se incrusta en él,
porque cambiaría el hash del commit. No se hizo push, PR, merge ni rebase.

## J. Pendientes por responsable

- **Javier:** revisar contratos con equipo, repetir sobre curated final,
  incorporar aportes PG/Hive, revisar conclusiones con ese soporte y ensayar
  defensa. Los componentes locales J3/J4 están implementados y probados;
  la integración externa no se declara terminada.
- **Edward:** curated/versionado/calidad, segunda fuente independiente,
  cobertura de dominios/años, ETL y S02/S08. Revisar duplicados, calificaciones,
  unidades y procedencia; la extracción experimental no resuelve esos temas.
- **Dylan:** dos nodos HDFS, seis operaciones, cinco consultas Hadoop/Hive,
  rutas/permisos/catálogos/versiones y tres repeticiones comparables Hive.
- **Fabio:** S05/S10, dashboard/adaptadores/almacenamiento final, lectura J4,
  filtros/actualización/paginación/KPIs/mapa, acceso y mediciones PostgreSQL.
- **Global:** dos fuentes reales independientes, PG actual mínimo, cuatro
  tecnologías consultables desde UI, dominios y despliegue final, defensa oral.

## K. Qué puede demostrar Javier

Seis análisis con límites matemáticos/estados/cobertura, procesamiento real del
millón existente, SQL/API/joins/ventanas, precisión de intercambio, benchmarks
equivalentes y publicación reproducible tipada. Guion/20 respuestas/comandos:
[defensa_sprint2_javier.md](defensa_sprint2_javier.md). Reproducir requiere el
entorno temporal o reconstruirlo; /tmp puede desaparecer tras reinicio.
La demostración integrada sigue dependiendo del equipo; no hay afirmación de
cumplimiento total de rúbrica, causalidad, predicción validada, fuente adicional
real ni clúster multinodo a partir de estos ensayos locales.

## Cierre de verificación

Última ejecución:138 pruebas Spark en195.564s, OK, exit0, sin SKIP ni fallos.
Con las24 pruebas J3 previamente revalidadas,162 métodos aprobados; no se suman
las múltiples ejecuciones de la batería para inflar ese número. Siete procesos
CLI de publicación y sus relecturas fueron correctos; cuatro rechazos exit2
esperados; CLI histórica S01 y demo de defensa correctas. Los dos errores de
invocación auxiliar anteriores quedaron registrados y corregidos.

Bloqueadas/no ejecutadas por ausencia de recursos: validación/benchmark PG
(acceso), HDFS/Hive multinodo/cinco consultas (despliegue), integración curated
aprobada (entrada Edward) y consumo dashboard/cuatro motores (aplicación Fabio).
No son SKIP ocultos ni PASS de infraestructura. Dos fuentes independientes y
cobertura real de dominios/años siguen pendientes del equipo.

compileall, ambas CLI --help, pip check, comparación de evidencias J3 y
comprobación de integridad/diff: exit0. Ningún archivo original eliminado;
solo tres originales cambiados dentro del alcance. El commit C incluye
únicamente estos tres documentos, sin datos, entornos ni archivos ajenos.

SHA-256 del log de la última regresión: `b9e047d5b8d8d65d6b019d66c9ca60b2b4703c7d45044ba2ff451bce63f0254b`.

## Inventario exacto de archivos por bloque

| Bloque | Estado | Archivo |
|---|---|---|
| A | A | `benchmarks/README.md` |
| A | A | `benchmarks/RESULTADOS_J3.md` |
| A | A | `benchmarks/__init__.py` |
| A | A | `benchmarks/comparar.py` |
| A | A | `benchmarks/contrato_resultados.py` |
| A | A | `benchmarks/ejecutar_mongo.py` |
| A | A | `benchmarks/ejecutar_spark.py` |
| A | A | `benchmarks/mongo.py` |
| A | A | `benchmarks/protocolo.md` |
| A | A | `benchmarks/pruebas/test_benchmarks.py` |
| A | A | `benchmarks/requirements.txt` |
| A | A | `benchmarks/resultados/j3-20261130/auditoria-inventario-mongo.txt` |
| A | A | `benchmarks/resultados/j3-20261130/auditoria-mongo-audit.txt` |
| A | A | `benchmarks/resultados/j3-20261130/auditoria-pg-audit.txt` |
| A | A | `benchmarks/resultados/j3-20261130/auditoria-volumen-mongo.txt` |
| A | A | `benchmarks/resultados/j3-20261130/comparacion.json` |
| A | A | `benchmarks/resultados/j3-20261130/mongo.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-diaria-indices_existentes-1.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-diaria-indices_existentes-2.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-diaria-indices_existentes-3.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-sensores-indices_existentes-1.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-sensores-indices_existentes-2.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/mongo-sensores-indices_existentes-3.json` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-base-1.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-base-2.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-base-3.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-shuffle2-1.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-shuffle2-2.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-diaria-shuffle2-3.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-base-1.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-base-2.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-base-3.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-shuffle2-1.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-shuffle2-2.txt` |
| A | A | `benchmarks/resultados/j3-20261130/planes/spark-sensores-shuffle2-3.txt` |
| A | A | `benchmarks/resultados/j3-20261130/pruebas-j3.txt` |
| A | A | `benchmarks/resultados/j3-20261130/snapshot.json` |
| A | A | `benchmarks/resultados/j3-20261130/spark.json` |
| A | A | `benchmarks/semantica.py` |
| A | A | `benchmarks/snapshot.py` |
| A | A | `docs/comparacion_tecnologica.md` |
| B | M | `docs/analisis_spark.md` |
| B | A | `docs/contrato_salidas_spark.md` |
| B | A | `docs/integracion_fabio_spark.md` |
| B | M | `spark/README.md` |
| B | M | `spark/cli.py` |
| B | A | `spark/exportar.py` |
| B | A | `spark/pruebas/RESULTADOS_J4.md` |
| B | A | `spark/pruebas/evidencias_j4/S01-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/S03-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/S04-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/S06-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/S07-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/S09-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/cli.json` |
| B | A | `spark/pruebas/evidencias_j4/real-S03-manifiesto.json` |
| B | A | `spark/pruebas/evidencias_j4/regresiones.json` |
| B | A | `spark/pruebas/test_exportar.py` |
| B | A | `spark/pruebas/test_publicacion.py` |
| B | A | `spark/publicacion.py` |
| C | A | `docs/RESULTADOS_INTEGRACION_SPRINT2.md` |
| C | A | `docs/cobertura_rubrica_sprint2.md` |
| C | A | `docs/defensa_sprint2_javier.md` |

A=archivo creado, M=modificado. Totales:60 creados,3 modificados,0 eliminados.


Cierre actual: [informe A–N del 02/12/2026](informe_cierre_integral_20261202.md),
con evidencia EPA real, cuatro motores y pendientes expresos. El historial se conserva.
