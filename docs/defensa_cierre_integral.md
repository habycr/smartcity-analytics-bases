# Defensa técnica del cierre integral — 02/12/2026

Guion técnico para revisión del equipo. Las cifras verificadas proceden del cierre
Ubuntu y no de los manifiestos Windows recibidos. El informe de cierre y su índice
de evidencias determinan qué pruebas terminaron y cuáles siguen bloqueadas. Este
guion no acredita una defensa oral ni experiencias personales de los integrantes.

## Problema, objetivo y arquitectura

El problema es analizar observaciones urbanas heterogéneas sin perder identidad,
procedencia, unidades o cobertura. El objetivo es consultar y visualizar datos con
trazabilidad y controles reproducibles. Los conteos de documentos, sensores,
eventos y vehículos representan entidades diferentes y no se intercambian.

```mermaid
flowchart LR
  EPA[ZIP EPA AQS] --> M[MongoDB: observaciones y documentos]
  EPA --> P[PostgreSQL: catálogo y mediciones EPA]
  NOAA[CSV NOAA ISD] --> R[RAW JSONL y manifiestos]
  SIM[Simulación con semilla 506] --> R
  M --> R
  R --> H[HDFS RAW: dos réplicas]
  H --> E[ETL PySpark: validación y cuarentena]
  E --> C[Curated Parquet]
  C --> HV[Hive: H01 a H05]
  C --> S[Spark: S01 a S10]
  S --> A[Publicaciones verificadas]
  A --> P
  P --> UI[Streamlit conectado]
  M --> UI
  HV --> UI
  A --> UI
  C --> UI
```

PostgreSQL aporta claves, relaciones, restricciones, vistas, funciones y publicación
transaccional de agregados. Mongo conserva documentos y BSON original en RAW;
sus índices y pipelines responden otras consultas. HDFS organiza archivos y replica
bloques; Hive consulta el histórico con SQL. Spark limpia y analiza mediante
DataFrames, joins, agrupaciones, ordenamientos y ventanas. Streamlit reúne sus
resultados sin sumar las copias PostgreSQL/Mongo de la misma población EPA.

## Datos reales y simulados

La carga aceptada contiene 2.000.000 de lecturas EPA de PM2.5/PM10 de 2025,
43.156 observaciones NOAA y 28.800 lecturas SIM. Se procesaron 2.071.989 entradas:
2.071.956 aceptadas, 14 rechazadas por conflicto de identificador y 19 duplicadas.
Los 62 eventos, 42 alertas y 23 incidentes son ilustrativos; no acreditan incidentes
municipales observados ni alertas regulatorias.

La selección EPA usa el primer millón válido cubierto por el catálogo de cada ZIP;
no es una muestra aleatoria ni un censo nacional. NOAA corresponde a LaGuardia,
Nueva York, estación 72503014732. La humedad se deriva del punto de rocío y la
temperatura mediante Magnus. No se atribuye esa geografía a sensores EPA ni se
correlacionan las dos fuentes solo porque compartan una fecha.

SIM tiene dos zonas y diez variables; sus coordenadas ausentes quedan nulas.
Energía de intervalo se expresa en kWh, velocidad en km/h y tiempo de viaje en
minutos. El número de lecturas no equivale a vehículos únicos. Las condiciones
originales EPA de concentración se conservan; el símbolo común µg/m³ no acredita
una conversión termodinámica entre LC y 25 C.

## ETL y contrato

El RAW conserva el documento original y la identidad tipada Mongo. El prefijo
incluye colección y tipo del ID; no incluye la base, por lo que se admite un solo
origen Mongo por snapshot, registrado en el manifiesto. Curated conserva
`sensor_id`, `zona_id`, `fecha_utc`, `variable`, `unidad`, `fuente` y `sintetico`.
Valores y umbrales son `Decimal(18,6)`; coordenadas `Decimal(9,6)`; instantes UTC.
La propuesta de contrato no implica ratificación general del equipo.

Las entradas inválidas van a cuarentena con motivo y línea RAW. Duplicados exactos
retienen una fila; IDs con contenidos distintos rechazan todas sus versiones.
Dos IDs para la misma observación se resuelven por identidad física y valor, con
registro de duplicados/conflictos. Las consultas analíticas reciben el DataFrame
validado y no inventan datos ni limpian silenciosamente otra vez.

Se recuperaron RAW desde HDFS y se compararon SHA-256. El ETL Ubuntu leyó URIs
`hdfs://` y terminó con código 0. Las cuatro colecciones Windows y Ubuntu coincidieron
por huellas independientes Arrow y `EXCEPT ALL` Spark en ambos sentidos; además
se comprobaron IDs únicos y referencias. La igualdad lógica no exige que los
archivos Parquet tengan nombres o bytes idénticos.

## HDFS, Hive y límites físicos

Dos DataNodes tienen UUID distintos. El factor dos significa que cada bloque
comprobado tiene dos ubicaciones DataNode; no duplica la población lógica. Los
contenedores comparten una máquina y un disco físico: esa réplica no protege
frente a la pérdida de la laptop o su disco y no sustituye un respaldo externo.

Las seis operaciones se demuestran en un directorio UUID propio: `mkdir`, `put`,
`ls`, `cat`, `get`, `rm`; el archivo recuperado debe conservar su hash. `fsck`
verifica ubicaciones reales de cada bloque y ausencia de corrupción. No se borra
histórico ni se reconstruyen volúmenes para mejorar los resultados.

HiveServer2 sirve JDBC/Thrift; Metastore registra esquemas y ubicaciones HDFS.
H01 cuenta por sensor y procedencia; H02 determina el sensor con más lecturas;
H03 resume temperatura histórica; H04 cuenta eventos por zona; H05 agrupa actividad
por sensor y día. Un control Arrow independiente debe coincidir con los TSV.
El motor usa MapReduce local y no dispone de YARN distribuido.

Conectar DBeaver con el JRE y `hive-jdbc-4.0.1-standalone.jar` verificados, URL
`jdbc:hive2://127.0.0.1:10000/smartcity_edward_s2_final_ubuntu_v1;auth=noSasl`,
usuario `hive`, sin contraseña. La prueba JDBC programática con el mismo JRE/driver
se distingue de un clic manual en DBeaver. Navegador: NameNode
`http://127.0.0.1:9870`, HiveServer2 `http://127.0.0.1:10002`.

## Consultas Spark e interpretación

| Consulta | Método y ejecución Ubuntu | Límite de interpretación |
|---|---|---|
| S01 | COUNT por sensor, cantidad descendente e ID ascendente; 270 sensores, suma 2.071.956 | Mide filas, no bytes ni calidad del instrumento |
| S02 | Eventos por zona/coordenadas/procedencia; 11 grupos, suma 62 | Coordenadas nulas no reciben puntos inventados |
| S03 | PM2.5 real por mes y serie; 1.450 grupos, suma 1.000.000 | Huecos no son ceros; separar fuente/unidad/tipo |
| S04 | Pearson vehículos/PM2.5 SIM-Z001 por hora; 1.440 pares, r≈0,9512700083 | Solo simulación, asociación sin causalidad |
| S05 | Ranking de zonas por actividad real; 182 grupos, suma 2.043.156 | Actividad significa lecturas; perfil SIM separado suma 2.880 |
| S06 | Temperatura NOAA diaria, media móvil y variación; 605 filas, 603 con media móvil | Describe histórico, no es predicción validada |
| S07 | Z-score interno PM2.5 real; 1.000.000 resultados | Candidatos estadísticos, no incidentes ni alertas automáticas |
| S08 | Categoría/severidad/procedencia; 3 grupos, suma 62 | GROUP BY, no K-means ni taxonomía universal |
| S09 | Celdas horarias homólogas NOAA 2024/2025, perfil mensual; 12 filas, 8 comparables | Cobertura explícita; no dos años completos equivalentes |
| S10 | Inventario de nueve consultas completadas del mismo snapshot | Consolida publicaciones; no suma poblaciones de métodos distintos |

En enero S09 comparó 744 celdas comunes: 2,81068548387097 °C frente a
0,27941084229395 °C. La diferencia de −2,53127464157702 °C describe esas celdas.
Un porcentaje sobre grados Celsius puede ser matemáticamente calculable y carecer
de interpretación física de razón; no defender −90,06 % como porcentaje de
energía térmica. Febrero distingue el año bisiesto y declara cobertura parcial.

Las salidas conservan manifiesto, versión de Spark, filtros, parámetros, esquema,
conteo, snapshot y run. El dashboard valida todo eso antes de leer páginas. Una
publicación con filtros diferentes se identifica como histórica. El cálculo bajo
demanda ejecuta un proceso PySpark aislado y no cambia automáticamente aprobaciones.

## PostgreSQL y conexión al dashboard

La instancia compartida requiere un rol autorizado y está bloqueada para `javier`.
No se crearon roles ni se cambiaron bases compartidas. La instancia privada usa
socket Unix propio y dos millones EPA reales, catálogo CSV versionado, lector de
solo SELECT y publicador limitado al esquema `dashboard_spark`. No se usa DEMO
para acreditar el funcionamiento EPA.

Q01–Q09 consultan principalmente catálogo/estado; Q10 usa la función de actividad
con límites `[desde,hasta)`. Una consulta sin filas puede ser correcta si no existe
fecha de instalación acreditada; no se inventa una fecha para llenar el gráfico.
Las pruebas históricas de restricciones usan fixtures transaccionales separados de
los controles EPA. Las pruebas nuevas contrastan catálogo y observaciones reales,
no solo conectividad. La exportación PostgreSQL es un snapshot CSV separado: no se
concatena a Mongo para duplicar EPA. El publicador debe demostrar idempotencia,
rechazo de un run cambiado y rollback sin cabecera parcial.

## Dashboard, rendimiento y escalamiento

El diseño original presenta cuatro dominios, tablas, mapas, filtros y procedencia.
Los KPIs se separan por fuente/naturaleza; los activos/inactivos proceden del
catálogo y no se deducen de que un sensor tenga lecturas. Sin cobertura, el estado
es explícito. Se revisan las 35 consultas pedidas, además de las complementarias PG.
La lectura Arrow por lotes de la portada sirve agregados de presentación; el ETL
y S01–S10 se ejecutan mediante PySpark real.

El benchmark compara el mismo COUNT EPA por sensor, orden y 2.000.000 de filas en
cuatro motores; comprueba resultados, calienta una vez y mide tres repeticiones.
La mediana reduce el efecto de un valor extremo. La carga PostgreSQL TEMP y la
preparación Spark persistido se miden aparte. No se igualan formatos, índices,
cache de sistema, memoria o almacenamiento: describe este despliegue, no una
superioridad universal. Los resultados concretos están en el informe final.

Con cien veces más datos, el tamaño RAW se estima en 243,45 GB y sus dos réplicas
en 486,90 GB antes de curated, analytics, temporales y metadatos. Son estimaciones
de capacidad, no mediciones de tiempo. Se requieren discos y hosts independientes,
ejecutores Spark, dimensionamiento de shuffle, particiones útiles, compactación,
monitorización y respaldo. Una laptop con `local[2]` no demuestra ese despliegue.

## Demostración reproducible y aportes humanos

Usar [cierre/README.md](../cierre/README.md) para comandos Ubuntu completos y nuevas
rutas de salida. No repetir cargas sobre IDs existentes. Para demostrar una
publicación ya aprobada, abrir su manifiesto y contrastar el mismo snapshot con el
dashboard; para HDFS, leer primero el reporte y `fsck`; para PostgreSQL, usar el
lector privado configurado y los controles EPA. Las capturas y logs finales están
indexados en el informe; solo presentar como ejecutado lo que tenga evidencia.

Preparación sugerida: Edward explica fuentes/calidad; Dylan HDFS/Hive/capacidad;
Javier métodos Spark, pruebas y benchmark; Fabio UI/SQL/publicaciones. Confirmar con
el equipo la distribución y el tiempo oficial, ensayar y cronometrar. Pendientes
humanos: reflexiones AF/AC por integrante, retroalimentación real, revisión cruzada
y defensa oral. No reemplazarlos por testimonios inventados.
