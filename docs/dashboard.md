# Dashboard SmartCity Analytics

## Alcance y auditoría

La rama de trabajo es `feature/sprint2-dashboard`, con base `cd02cd1`. Al iniciar, `HEAD` coincidía con la referencia local `origin/development` y el árbol estaba limpio. El repositorio ya incluía consultas PostgreSQL y MongoDB Q01–Q10, el protocolo J3, publicaciones y pruebas de Spark para S01/S03/S04/S06/S07/S09, e informes de integración. El dashboard incorpora esos contratos y las dos contribuciones Spark de Fabio, S05 y el consolidado S10. El mapa y la navegación forman parte de una sola aplicación.

El requisito de interfaz procede del enunciado, pp. 17–19, y la defensa en vivo, p. 21. La división de trabajo asigna F1–F4 en pp. 6–8. La rúbrica adjunta evalúa integraciones, KPIs, filtros, actualización, tabla y mapa según los datos, además de la presentación analítica. S10 se incluye por el enunciado y la división. El informe del Sprint 1 se usó como antecedente de persistencia y de identidad, unidades y fechas. Las evidencias previas corresponden a sus propias ejecuciones. Los documentos de origen consultados están en `.local-context/`. [Integración Sprint 2](RESULTADOS_INTEGRACION_SPRINT2.md) · [Evidencia J3](../benchmarks/RESULTADOS_J3.md) · [Evidencia J4](../spark/pruebas/RESULTADOS_J4.md)

## Arquitectura y trazabilidad

| Capa | Responsabilidad |
|---|---|
| `app/streamlit_app.py` y componentes de interfaz | Resumen urbano, exploración de consultas, controles, estado de motores, tablas y gráficos. |
| `app/catalog.py`, `app/contracts.py`, `app/config.py` | Identificador compuesto motor/consulta, parámetros reconocidos, filtros con capacidades explícitas, estados, límites y configuración. |
| `app/services/overview.py` | Poblaciones canónicas, registro de indicadores, cálculo y reglas de cobertura. |
| `app/adapters/` | Adaptación a cada motor y escenario sintético separado. La interfaz indica cuándo falta configuración, cuando una consulta vacía carece de cobertura y cuándo falla una operación. |
| `spark/consultas/S05.py`, `spark/reporte_consolidado.py`, `spark/publicacion.py` | Cálculo con Spark, consolidación de ejecuciones y protocolo de publicación. |
| `postgres/publicar_spark.py` y `postgres/publicacion_spark/` | Publicador explícito con esquema independiente y rol de escritura separado del dashboard. |

Las fechas son UTC y el rango de cálculo es semiabierto `[desde, hasta)`. El último día que el usuario selecciona como inclusivo se convierte al inicio UTC del día siguiente. Los filtros aplican a las dimensiones realmente disponibles antes del cálculo. Cuando un agregado ya está calculado, se conservan su período, parámetros, `snapshot_id` y `run_id`. La actualización invalida los resultados conectados de la sesión y vuelve a consultar los datos o las publicaciones aprobadas. El escenario público simulado usa una caché acotada por filtros y tiempo. Los servicios limitan las filas enviadas a la UI y cierran los cursores y conexiones utilizados.

El escenario sintético y la vista conectada identifican su procedencia. En las series y tablas se conservan las dimensiones de variable, unidad, fuente y naturaleza cuando el contrato las ofrece. Los identificadores, decimales y marcas temporales se mantienen en la capa de consulta. Las conversiones a punto flotante se limitan a la representación gráfica. Una selección sin evidencia de cobertura se presenta como N/D o un estado explícito. En mapas, solo se usan coordenadas de la población mostrada. Las posiciones del escenario Demo son simuladas.

## Fórmulas y cobertura de indicadores

El registro de `app/services/overview.py` define indicador, unidad, campo y método. Las fórmulas se aplican a la población filtrada de la vista. En Demo el origen es el escenario SmartCity. En modo Conectado el resumen utiliza PostgreSQL como población canónica mediante `vw_exportacion_hdfs` y el catálogo correspondiente. Mantiene los dominios sin cobertura disponible para que se puedan auditar. Las copias de una misma observación en motores distintos se vinculan mediante identificadores y se mantienen fuera de los conteos del resumen.

| Dominio | Indicadores, unidades y método |
|---|---|
| Movilidad | Vehículos detectados en vehículos por suma de intervalos, velocidad en km/h como media de observaciones, congestión porcentual como media del índice del escenario, accidentes e incidentes por ID único de categoría Movilidad y duración media de viaje en minutos. El perfil horario agrupa detecciones por hora UTC. |
| Ambiente | Temperatura en °C, PM2.5/PM10 en µg/m³, CO₂ en ppm y humedad relativa en porcentaje, como suma de valores dividida entre conteo compatible. Las alertas ambientales se cuentan por ID único. Los umbrales y alertas de prueba del escenario son académicos. |
| Energía | Consumo total en kWh incrementales, media por zona cubierta, consumo por hora observada y pico por intervalo. El perfil horario suma energía por hora UTC. La variación porcentual usa `(actual − anterior) × 100 / anterior` sobre dos ventanas consecutivas comparables de igual extensión. Una base nula o cero y una cobertura incompleta muestran N/D. |
| IoT | Sensores distintos, estados activo/inactivo según catálogo, filas de mediciones y alertas únicas. Las tasas históricas son `lecturas ÷ duración cubierta` en minuto, hora, día y segundo. La tasa conectada usa el intervalo entre observaciones y requiere una naturaleza homogénea. El detalle permite contar por minuto, hora o día en UTC, mostrando solo intervalos observados y separando fuente y naturaleza. |

En Conectado se muestran los promedios PM2.5/PM10 cuando hay una única serie compatible por variable, así como métricas de catálogo y observaciones con cobertura. Los indicadores de movilidad, energía, temperatura, humedad, CO₂ y alertas dependen de campos y poblaciones canónicas ya validados. PM2.5 y PM10 se calculan por separado. La agrupación MongoDB de mediciones conserva también `procedencia.unidad_original` cuando existe. La etiqueta EPA común `µg/m³` por sí sola no acredita equivalencia entre las condiciones LC y 25 °C.

## Integración por motor

### PostgreSQL y MongoDB

En PostgreSQL, `Q01–Q10` exponen las consultas vigentes con parámetros; `C01–C05` añaden el catálogo complementario. Q07 conserva la prueba de falta de actividad `NOT EXISTS`. Q09 usa `vw_resumen_sensores_ubicacion` y Q10 `fn_actividad_sensores`. Las fechas nulas de instalación permanecen fuera del agrupamiento anual y se informan aparte. C05 usa la vista materializada vigente con aviso de frescura. La actualización de la vista corresponde a su mantenimiento habitual por un rol autorizado. La conexión usa transacciones de lectura, UTC y tiempos de espera. [Mejoras PostgreSQL Sprint 2](postgres/mejoras_sprint2.md)

El caso aislado de particionamiento crea dos particiones temporales por año y consulta una ventana semiabierta. Se verificaron el total, el conteo y la exclusión de la partición del año siguiente en `EXPLAIN`. El resultado registra comportamiento del plan en PostgreSQL 17.11 sobre tres filas de prueba.

El adaptador MongoDB usa `find` y el Aggregation Framework en el servidor. Q01 requiere `sensor_id`, Q02 requiere el intervalo UTC y Q09 requiere además variable y unidad. Q10 admite un rango inclusivo y el umbral estricto del script original. Q04 y Q08 operan sobre eventos e incidentes y aplican `categoria` sin atribuirles tipo de sensor o variable de medición. Los grupos conservan fuente y naturaleza, así como unidad y condición original donde corresponde. Los cursores de lectura tienen orden estable y un desplazamiento acotado. [Contrato MongoDB](contrato_mongo.md)

### Spark

El dashboard consume ejecuciones `COMPLETADO` de un índice JSON explícito de aprobación. La carpeta identificada por `run_id` contiene `manifiesto.json` y salidas particionadas de Parquet y JSONL conforme al contrato. El adaptador comprueba el esquema y el conteo, usa lotes acotados y pagina con un orden estable. Cuando cambian los filtros, una publicación aprobada se identifica como histórica. Las consultas disponibles se pueden recalcular bajo demanda si el intérprete y la entrada curated están disponibles. Cada proceso de la aplicación admite un cálculo Spark a la vez, con un tiempo de espera y almacenamiento temporal propios. S04 informa el coeficiente y el soporte de pares. S06 conserva la identificación de la ventana completa. S07 presenta anomalías estadísticas con su población. S09 compara años y celdas compatibles e informa cobertura parcial. S05 clasifica zonas por registros de lectura, separando fuente y naturaleza, con desempate determinista. El perfil horario de S05 requiere una variable de movilidad reconocida. S10 resume cobertura, versión, parámetros y `run_id` de publicaciones validadas del mismo snapshot mediante Spark. [Contrato Spark](contrato_salidas_spark.md) · [Comandos de ejemplo del equipo](integracion_fabio_spark.md)

Para publicar agregados a PostgreSQL, prepara la migración separada en una copia autorizada y ejecuta con un rol independiente identificado por `SMARTCITY_PG_PUBLISH_DSN`. El publicador valida manifiesto, esquema, conteo, duplicados, unidad y huella, y registra datos y ejecución en una transacción. Reaplicar contenido idéntico conserva el resultado registrado. Una colisión de `run_id` con contenido distinto falla. S07 se mantiene fuera de la publicación de agregados porque conserva detalle de observación.

```bash
psql -X --dbname BASE_LOCAL_AUTORIZADA --file postgres/publicacion_spark/01_esquema.sql
.venv-dashboard/bin/python -m postgres.publicar_spark /ruta/al/run-aprobado --apply
```

### Hive/HDFS y entregas pendientes

| Responsable | Archivo o contrato esperado | Validación de aceptación |
|---|---|---|
| Dylan | HiveServer2 local de lectura y `H01.sql`–`H05.sql` en `SMARTCITY_HIVE_QUERIES`. Cada archivo contiene un `SELECT` o CTE con alias únicos, sin terminador final, `ORDER BY` determinista y `LIMIT %(offset)s, %(limit)s`. Los filtros opcionales `%(desde)s`, `%(hasta)s`, `%(zona)s`, `%(variable)s`, `%(tipo)s`, `%(fuente)s`, `%(naturaleza)s` representan ausencia con `NULL`. | Instalar `app/requirements-hive.txt` en el entorno Dashboard, comprobar el estado Hive y ejecutar H01–H05 desde el selector. Acreditar el procesamiento y los nodos HDFS con la evidencia del equipo, incluida la salida autorizada de `hdfs dfsadmin -report`. |
| Edward | Implementaciones y esquema de S02 geográfico y S08 categórico, con manifiesto del snapshot curated, referencias de zona y etiquetas de fuente/naturaleza. | Ejecutar sus pruebas Spark y exportaciones aprobadas; comprobar S02/S08 en el selector con filas conocidas y cobertura documentada. |
| Edward y Fabio | Campos y unidades validados para movilidad, temperatura, humedad, CO₂, energía, alertas y coordenadas. Definir la población canónica y conciliar identificadores de catálogo. | Comparar en modo Conectado períodos, resultados, unidades y conteos contra una consulta independiente sobre la misma población, conservando muestras y procedencia. |
| Fabio | Acceso autorizado a copia PostgreSQL y snapshot del benchmark compartido. La evidencia se registra por motor y población según el protocolo J3. | Comprobar `benchmarks/protocolo.md`, ejecutar al menos tres repeticiones comparables por variante y verificar huellas, resultados y versión. |

Las dos fuentes independientes y los volúmenes mínimos de 100 MB, 100.000 registros PostgreSQL, 500.000 documentos MongoDB y 1.000.000 registros procesados con Spark se revisan por manifiesto y ejecución. Los reportes históricos orientan esa verificación. Las muestras de defensa permiten demostrar interactividad y exactitud de casos pequeños. [Evidencia histórica y cobertura](cobertura_rubrica_sprint2.md)

El benchmark PostgreSQL comparable sigue bloqueado por el archivo `datos.jsonl` del snapshot J3 `mongo-demo1m-20261130`. La rama conserva el manifiesto y las huellas, y los ZIP EPA locales permiten una prueba distinta. Se requiere la población exacta del snapshot compartido antes de comparar métricas.

## Matriz de cobertura del dashboard

`VERIFICADO` se refiere a la prueba indicada en esa fila. `IMPLEMENTADO_NO_INTEGRADO` identifica código disponible que requiere recursos autorizados. `BLOQUEADO` señala una dependencia externa ausente, y `PENDIENTE` indica una comprobación por realizar. Los resultados de producción y los de demostración se documentan por separado.

| Requisito | Archivo o contrato | Prueba o evidencia | Estado |
|---|---|---|---|
| Panel, KPIs, períodos, zonas, tipos, cuatro gráficos, mapa y detalle | `app/streamlit_app.py`, `app/services/overview.py`, `tests/integracion/visual_dashboard.py` | Playwright en Brave, 1280, 1440 y 1920 px. Se comprobó el cambio aplicado en los indicadores, la capa de calor, la consulta y la búsqueda. | `VERIFICADO` en Demo. Cobertura de los cuatro dominios en Conectado `PENDIENTE`. |
| PostgreSQL Q01–Q10 y complementarias | `app/adapters/postgres.py`, `app/tests/test_postgres.py` | Comparación de las 15 consultas con sus scripts, filtros UTC, esquema, permisos y lectura en PostgreSQL 17.11. | `VERIFICADO` en clúster efímero; base del equipo `PENDIENTE`. |
| MongoDB Q01–Q10 | `app/adapters/mongo.py`, `tests/integracion/test_mongo_hive.py` | Despacho de diez consultas, UTC, filtros, límites y precisión Decimal128 en pruebas aisladas. | `VERIFICADO` en pruebas aisladas. Ejecución con base integrada `PENDIENTE`. |
| Hadoop/Hive H01–H05 | `app/adapters/hive.py`, `tests/integracion/test_mongo_hive.py` | Probar resolución del contrato, límites y enlace de parámetros con conexión aislada. | Adaptador `VERIFICADO` en pruebas aisladas. Consultas y despliegue del equipo `BLOQUEADO`. |
| S01/S03/S04/S06/S07/S09 | `spark/consultas/`, `docs/contrato_salidas_spark.md` | Publicaciones locales genuinas consumidas por la app. S03 real contrastó 1 000 observaciones EPA con 45 grupos publicados. | `VERIFICADO` con escenario sintético y muestra EPA para S03. Snapshot final `PENDIENTE`. |
| S05 y S10 | `spark/consultas/S05.py`, `spark/reporte_consolidado.py` | Ranking de cuatro zonas y consolidado de nueve estados. Cálculo interactivo de S05 comprobado en Brave. | `VERIFICADO` en Demo. Snapshot de entrega `PENDIENTE`. |
| S02 y S08 | `app/catalog.py` | Revisar módulos, esquemas, fuentes y manifiestos de Edward antes de aprobar ambos `run_id`. | `BLOQUEADO` por contrato y datos de integración. |
| Publicación de agregados en PostgreSQL | `postgres/publicar_spark.py`, `postgres/publicacion_spark/` | En clúster efímero, publicar un Parquet S09 de 40 filas dos veces, rechazar colisiones y comprobar reversión transaccional. | `VERIFICADO` en copia aislada. Integración final `PENDIENTE`. |
| Frescura, fallos y trazabilidad | `app/config.py`, adaptadores y manifiestos | Pruebas de filtros efectivos, lectura histórica, validación de conteos, ausencia de sustitución por Demo y estados visuales. | `VERIFICADO` en aislamiento. Estado final de servicios `PENDIENTE`. |

## Evidencia local

- Python 3.13.5, Streamlit 1.67.0, Java 21, Spark 4.0.1 y PostgreSQL 17.11. La prueba PostgreSQL usó un clúster efímero con socket Unix y TCP deshabilitado. Las consultas MongoDB y Hive se comprobaron con dobles de los clientes respectivos.
- `tests/integracion` pasó 22 pruebas, `app/tests` pasó 10 y `spark/pruebas` pasó 142 en 149,085 s. El publicador se probó contra el PostgreSQL efímero con un Parquet producido por Spark. `pip check` confirmó las dependencias instaladas.
- Playwright verificó HTTP, navegación, cuatro gráficos, mapa sin red, filtros, búsqueda, estado degradado y recálculo S05. Las capturas locales están en `artifacts/dashboard-visual/`. Una carga local de la portada tomó 3,523 s hasta mostrar los gráficos. Una ejecución independiente de S05 bajo demanda tomó 21,327 s, incluidos inicio de JVM, cálculo, publicación temporal y lectura de resultados.
- La muestra EPA de S03 contiene 500 lecturas PM2.5 y 500 PM10 con sus condiciones de origen. La relación de 1 000 lecturas y 45 grupos se comprobó en Spark y nuevamente al consumir el Parquet desde el adaptador conectado.

## Guía breve de defensa

1. Arranca el dashboard según el README y revisa el modo, el período activo y el estado de cada motor. En Demo, explica qué datos son simulados. [Arranque](../app/README.md)
2. Aplica un período, una zona y un tipo. Compara el cambio de KPIs, serie, barras, distribución y puntos del mapa. Abre la tabla y comprueba su paginación o búsqueda.
3. Abre el centro de consultas. En PostgreSQL usa Q09 para mostrar la vista y Q10 para el intervalo UTC aplicado a la función. En MongoDB muestra Q09 con variable y unidad y revisa la trazabilidad de grupos.
4. En Spark, enseña el resultado de S05 y su `run_id`. Abre S10 para comprobar que consolida publicaciones del mismo snapshot. Contrasta S04 o S09 con su muestra o cobertura antes de interpretar el resultado.
5. Si el servicio Hive está disponible, ejecuta H01 y comprueba con el equipo la tabla y la ruta HDFS. Si falta el contrato o el servicio, muestra el estado explícito y señala qué evidencia hace falta para acreditar el requisito.
