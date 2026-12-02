# Cobertura del enunciado oficial — cierre integral Ubuntu

Revisión del 02/12/2026. Fuente normativa: `CE3101_Enunciado_Proyecto_II_Semestre_2026.pdf`,
28 páginas, matriz de calificación final de **12 criterios / 100 puntos**. No se
asigna una nota automática. La transcripción histórica de siete criterios del
30/11 se conserva en su documento, pero no reemplaza esta matriz del enunciado.
La portada del PDF dice CE-3191 aunque el nombre recibido contiene CE3101; el
equipo debe confirmar ese dato administrativo sin alterar los requisitos técnicos.

La evidencia real y su estado final están en el informe de cierre. Los enlaces
a código acreditan implementación; las ejecuciones, resultados y capturas
acreditan funcionamiento. Un servicio compartido bloqueado no se presenta como
verificado por haber probado una instancia privada.

| Criterio oficial | Puntos | Implementación y evidencia que se debe revisar | Responsable y límite |
|---|---:|---|---|
| 1. Cuadro comparación tecnológica | 7 | `docs/comparacion_tecnologica.md`, benchmark EPA de cuatro motores, planes, calentamiento y tres repeticiones, mediana y variante Spark | Javier consolida; Fabio/Dylan/Edward revisan población y alcance; los valores finales están en el informe |
| 2. Dashboard (interfaz) | 14 | `app/streamlit_app.py`, cuatro dominios, filtros, KPIs, tablas, mapa y procedencia; recorrido original y conectado en Chromium, AppTest | Fabio; los cambios funcionales descritos recibieron autorización expresa; sin rediseño |
| 3. Consultas de cada tecnología | 15 | PostgreSQL Q01–Q10 y C01–C05, Mongo Q01–Q10, Hive H01–H05, Spark S01–S10; controles de contenido y acceso desde widgets | Responsabilidades originales preservadas; 35 obligatorias y cinco complementarias PG |
| 4. Documento técnico | 10 | Informe A–N, contratos, fuentes, calidad, arquitectura, reproducción, comparación, recursos, límites y evidencias | Equipo; Javier integra evidencia técnica; revisión humana del informe pendiente |
| 5. Código fuente | 2 | Lectura/CLI/funciones analíticas separadas, paquetes por motor, dos entornos de cierre, pruebas históricas intactas y nuevas validaciones | Cada autor conserva atribución; commits locales revisables, sin push/PR/merge |
| 6. PostgreSQL (CTEs y Window Functions) | 7 | SQL original y adaptador; dos millones EPA, seis vistas, dos materializadas, función/procedimiento, índices, restricciones, auditoría, particiones, publicador y exportación HDFS | Fabio y Dylan; instancia privada comprobada; acceso compartido `BLOCKED`, sin cambios en roles o bases compartidas |
| 7. MongoDB (Aggregation Framework) | 7 | Dos millones EPA + 23 auxiliares; diez consultas con expectativas independientes, tipos BSON, catálogo, índices e idempotencia original EPA | Edward; Mongo privado 8.0.38, servicio anterior intacto; no replica set/sharding acreditados |
| 8. HDFS (gestión y almacenamiento) | 7 | Cinco servicios, dos DataNodes/UUID, Safe Mode OFF, bloques y réplicas reales, seis operaciones, SHA de recuperación, snapshots previos | Dylan; dos contenedores en una máquina/disco, sin HA física; fallos iniciales y correcciones conservados |
| 9. Apache Spark (DataFrames y SQL) | 7 | ETL directo HDFS, 2.071.956 lecturas aceptadas, EXCEPT ALL Windows/Ubuntu, S01–S10 y publicaciones, ventanas/joins y benchmark | Javier; S02/S08 de Edward, S05/S10 de Fabio; `local[2]` no equivale a ejecutores en varios hosts |
| 10. Interfaz gráfica analítica | 7 | Gráficos, mapa sin coordenadas inventadas, volumen IoT, tablas, fuentes/naturaleza y cálculos bajo demanda; capturas reales y controles de anchos | Fabio; Arrow por lotes sirve presentación, PySpark ejecuta ETL/análisis; alcance de cada visualización explícito |
| 11. Defensa oral y sustentación técnica | 15 | `docs/defensa_cierre_integral.md`, comandos, cifras verificadas y limitaciones; explicar fuentes, réplicas, métodos y rendimiento | Equipo; guía preparada, ensayo cronometrado y defensa oral **pendientes humanos** |
| 12. Documento de atributos | 2 | Fuentes/tipos/restricciones en contratos; propuesta técnica AF/AC y análisis financiero con mediciones/estimaciones separadas | Equipo; cada integrante debe completar aplicación, impacto y retroalimentación propios; no se inventan testimonios |

## Condiciones de aceptación y evidencia

| Requisito concreto | Implementación / control | Evidencia del cierre |
|---|---|---|
| Dos fuentes reales y volumen original | Dos ZIP EPA + dos CSV NOAA; 114.710.121 bytes; NOAA/SIM reproducido sin red | Recepción, hashes y reproducción byte a byte; originales de catálogo EPA ausentes, catálogo CSV versionado |
| PostgreSQL ≥100.000 | 2.000.000 EPA, catálogo 1.528 sensores y particiones 100.000 | Carga privada, control de población y Q01–Q10, adaptador, SQL de integridad y bordes |
| MongoDB ≥500.000 | 2.000.000 lecturas reales, tipos BSON y referencias | Restauración sin `--drop`, auditoría original ZIP/Mongo/curated y diez consultas |
| Spark ≥1.000.000 | 2.071.989 entradas, 2.071.956 aceptadas, 14 rechazadas, 19 duplicadas | ETL `hdfs://`, conteos por fuente, EXCEPT ALL y manifiestos nuevos |
| Consistencia de IDs/decimales/UTC | Propuesta `docs/contrato_sprint2.md` más contratos Sprint 1 | Fingerprints y referencias; Q10 excluye 1.728 instantes UTC de 2026 en su ventana anual 2025 |
| HDFS, Hive y recuperación | Factor dos por bloque, TSV H01–H05, control Arrow y CSV PostgreSQL separado | Topología, fsck, seis comandos, hashes y resultados completos |
| Análisis temporal/correlación/anomalías | S03/S04/S06/S07/S09 reales o sintéticos según cobertura | S04 solo SIM; S09 NOAA 2024/2025 con cobertura; no causalidad, predicción ni alertas regulatorias |
| Dashboard integrado | Lectores reales y publicaciones del mismo snapshot | Pruebas por widgets, navegación, filtro, mapa, capturas y recálculo; estados históricos explícitos |
| Rendimiento y recursos | Misma población EPA y resultados, caches/formatos explícitos, mediciones separadas de preparación | Tabla final y planes; no ranking universal ni tiempos de copia comparados con consultas |

## Discrepancias y alcance

Prima el enunciado para S10 y los 12 criterios. Las guías recibidas con comandos
Windows, aplicación de parches o publicación remota no autorizan sobrescribir
manifiestos, modificar pruebas ni hacer push/merge. Se usa otra rama/worktree desde
`origin/development` y una ejecución Ubuntu nueva. El ETL en laptop usa menos RAM
que el ensayo Windows; los tiempos no son un benchmark equivalente entre equipos.

La autorización de Fabio cubre el diff funcional presentado y la separación de
etiquetas por fuente/naturaleza. No constituye aprobación general del contrato de
Edward por todos los integrantes. La falta de credenciales compartidas se registra
como `BLOCKED`; los resultados privados EPA acreditan esa instancia y población.
Los ensayos de fixtures se identifican y no sustituyen la prueba de millones real.
