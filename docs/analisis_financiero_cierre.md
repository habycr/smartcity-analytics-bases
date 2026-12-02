# Análisis financiero y estrategia Big Data — cierre 02/12/2026

Aporte técnico preparado por Javier para el bloque D1–D4 de Dylan, con el aporte
original de [Edward](cierre_evidencias_edward.md). Es un análisis de recursos y
compromisos; no atribuye reflexiones personales a Dylan ni a otros integrantes.
Los resultados definitivos y sus evidencias se registran en el informe de cierre.

## Problema económico y decisión técnica

El equipo reutiliza un computador y servicios locales existentes. Esto evita un
desembolso de nube durante esta ejecución, pero no implica coste económico cero:
existen depreciación del equipo, electricidad, ocupación de disco, mantenimiento
y tiempo de las personas. No se hicieron despliegues ni modificaciones en Azure.
No se consultaron ni presentan tarifas comerciales como precios actuales.

El host dispone de aproximadamente 15 GiB de RAM utilizable y ocho CPU lógicas.
El almacenamiento observado es un ADATA XPG EX500, anunciado por Linux como
rotacional, de 698,6 GiB; `/home` y `/` están en particiones del mismo dispositivo.
Los dos DataNodes son contenedores sobre ese host y disco: protegen frente al
fallo de un proceso o volumen lógico aislado, no frente a pérdida del computador,
disco físico, kernel o fuente eléctrica. Un respaldo externo sigue siendo necesario.

La primera transferencia de 2,4 GB excedió los límites del NameNode (512 MiB);
el segundo intento excedió los límites de ambos DataNodes (384 MiB). Los eventos
OOM y reinicios se conservaron. Se fijaron límites de 1 GiB por NameNode/DataNode,
640 MiB para Metastore y 1.600 MiB para HiveServer2: **5,1875 GiB de límites**,
no RAM preasignada ni consumo constante. Spark usa dos hilos y heap de 1.536 MiB,
con memoria nativa adicional y spill a disco. Estos recursos compiten con VS Code,
navegador, MongoDB y PostgreSQL. La ejecución secuencial reduce el riesgo de OOM
y hace visible el coste de I/O. No se cerraron aplicaciones ajenas.

## Almacenamiento y transferencia

Los valores siguientes describen la entrega de Edward, comprobada por hashes;
la publicación Ubuntu y el uso total del clúster deben tomarse de las evidencias
finales. No se suman dos réplicas como dos poblaciones de observaciones.

| Concepto | Bytes | Significado |
|---|---:|---|
| RAW Mongo + NOAA/SIM | 2.434.514.175 | JSONL lógico, incluye sobre normalizado y BSON original |
| RAW de lecturas | 2.434.438.155 | Población de entrada de lecturas antes de limpieza |
| Parquet de lecturas Windows | 106.324.494 | Proyección, limpieza y compresión; no solo compresión |
| Fuentes recibidas | 114.710.121 | Dos ZIP EPA y dos CSV NOAA; no CSV EPA descomprimidos |
| Respaldo Mongo comprimido | 71.000.445 | Respaldo de 2.000.023 documentos |
| Paquete del dataset | 384.182.001 | Transporte del RAW, curated y resultados Windows |

La disminución aparente RAW lecturas → Parquet de la entrega es aproximadamente
95,63 %. También intervienen selección de columnas y eliminación documentada de
rechazos/duplicados: no es una comparación aislada entre códecs. El RAW conserva
información de auditoría que curated no pretende reemplazar.

Con replicación dos, una publicación completa del RAW requiere al menos
4.869.028.350 bytes de bloques de datos, más checksums y metadatos. Curated,
analytics y manifiestos añaden almacenamiento replicado. La recuperación temporal
y el staging del cliente pueden añadir otra copia local de un archivo grande.
Los intentos fallidos y snapshots anteriores tienen coste adicional y se inventarían
por separado; no se borran para mejorar artificialmente una cifra.

Un presupuesto reproducible para capacidad es:

```text
HDFS físico ≈ 2 × (RAW + curated + analytics) + checksums + metadatos
Disco adicional ≈ originales + respaldos + PostgreSQL + sus índices
                + MongoDB + sus índices + temporales de transferencia/shuffle
Margen operativo > máximo temporal observado + crecimiento esperado
```

## Modelo de coste, sin precios inventados

Para una evaluación monetaria, el equipo debe aportar facturas o cotizaciones con
fecha y moneda. Mientras faltan, se conservan las variables:

```text
C_total = C_depreciación + C_energía + C_almacenamiento_incremental
        + C_transferencia + C_mantenimiento + C_horas_equipo
C_energía = potencia_media_medida_kW × horas_ejecución × tarifa_kWh
C_depreciación = (precio_equipo - valor_residual) / vida_útil_en_horas × horas_asignadas
C_mantenimiento = horas_soporte × coste_hora_acordado
```

La potencia eléctrica y el coste/hora no se midieron; no pueden deducirse de
`docker stats`. Los tiempos de consulta y ETL sí pueden medirse, pero el tiempo
cliente no equivale automáticamente a horas de trabajo humano. Las pruebas de
volumen, recuperación y fallos consumen recursos aun cuando no producen un
resultado aprobado. Ese coste forma parte del proceso de ingeniería.

En un eventual despliegue de nube, separar almacenamiento replicado, máquinas,
tráfico de salida, copias de seguridad, observabilidad y soporte. Comparar ofertas
solo después de verificar tarifas actuales y región; no extrapolar una factura
desde los tiempos de una laptop. No se contrató ningún recurso.

## Si el volumen aumenta cien veces

Con la misma representación, la entrada de lecturas aumentaría a unos
207,2 millones de registros y el RAW total a aproximadamente 243,45 GB lógicos;
su replicación dos consumiría aproximadamente 486,90 GB antes de otros costes.
Son **estimaciones lineales de tamaño**, no mediciones ni predicciones de latencia.
El Parquet puede tener otra relación de compresión al cambiar cardinalidad,
particiones o distribución de valores.

La laptop dejaría de ser una opción suficiente para probar simultáneamente todos
los motores y fallos físicos. Serían necesarias decisiones distintas:

- Distribuir DataNodes en máquinas/discos independientes y planificar capacidad,
  redundancia, red, respaldo y alta disponibilidad del NameNode.
- Ejecutar Spark con ejecutores distribuidos, memoria y shuffle dimensionados;
  evitar trasladar todo el dato al driver. `local[2]` actual no demuestra ese escenario.
- Particionar curated por fuente/fecha/variable cuando lo justifiquen los filtros,
  compactar archivos pequeños y medir poda de particiones. Los bloques de esta
  configuración son lógicos, no máquinas ni observaciones adicionales.
- Evaluar SQL particionado e índices con planes reales, y posibles estrategias
  Mongo según claves de acceso. Más índices también consumen disco y escrituras.
- Servir al dashboard agregados y páginas acotadas. La lectura Arrow por lotes
  evita materializar millones en pandas, pero no elimina el coste de escanear el
  histórico; a mayor escala conviene consumir agregados Spark publicados.

## Criterio de selección de tecnologías

PostgreSQL aporta integridad relacional y operaciones sobre catálogos y agregados.
MongoDB conserva documentos y procedencia flexible con agregación e índices.
HDFS organiza histórico inmutable y réplica de bloques; Hive permite SQL sobre ese
histórico. Spark transforma, valida y aplica ventanas, joins y estadística sobre los
archivos. Mantener los cuatro tiene coste operativo; se justifica por necesidades
concretas del proyecto y no por ser herramientas intercambiables.

La comparación experimental utiliza la misma población EPA y verifica resultados
antes de medir. Los tiempos de subir o recuperar HDFS no se comparan con una
consulta SQL. El benchmark temporal PG no representa una tabla productiva con
índices; la variante Spark persistida excluye la preparación, medida por separado.
Las diferencias de formato, caché, memoria y paralelismo se documentan junto a los
tiempos. No existe un ganador universal derivado de un único COUNT por sensor.

## Atributos y aportes pendientes

**Aplicación AF:** se usaron medidas de capacidad, memoria, réplicas y tiempos para
seleccionar límites y ordenar etapas, preservando trazabilidad y evitando servicios
de pago. **Impacto social:** una arquitectura que distingue observación, simulación
y cobertura puede evitar decisiones municipales engañosas y gasto injustificado.
**Retroalimentación técnica:** presupuestar staging, shuffle, índices y fallos desde
el inicio; medir antes de recomendar escalamiento o un motor.

Esta es una síntesis técnica propuesta. Cada integrante debe completar y revisar
su propia aplicación, impacto social y retroalimentación AF/AC; no se inventan
experiencias o conclusiones personales. El aporte de Edward permanece atribuido
en su documento. La defensa humana y su evaluación corresponden al equipo.

## Medición final de almacenamiento del cierre

Medidas del 02/12/2026, preservando snapshots anteriores e intentos fallidos:

| Directorio HDFS | Bytes lógicos | Bytes con réplicas reportados por du |
|---|---:|---:|
| /smartcity/analytics | 578289003 | 1156578006 |
| /smartcity/curated | 132541263 | 265082526 |
| /smartcity/metadata | 23252 | 46504 |
| /smartcity/pruebas | 38 | 76 |
| /smartcity/raw | 2980857906 | 5961715812 |

Estos totales incluyen las publicaciones históricas. Los RAW válidos actuales
ocupan 2.396.706.423 bytes Mongo v3 y 37.810.216 complementarios, incluidos sus
manifiestos. Los dos intentos Mongo fallidos muestran 32.204 bytes publicados
cada uno y no tienen manifiesto final aprobado. No se suman réplicas como datos
analíticos ni capacidades DataNode como dos discos independientes.
El consumo DFS administrativo y du tienen alcances distintos (bloques y metadatos
frente a árboles de archivos); se conservan ambos registros, sin forzar igualdad.

Mongo privado: lecturas BSON 770.063.130 bytes, almacenamiento WiredTiger
163.913.728 e índices 388.481.024. PostgreSQL medicion: 379.125.760 bytes con
160.374.784 de índices incluidos, no sumarlos de nuevo. El CSV PG de dos millones
ocupa 322.669.749 bytes. Las cifras no comparan representaciones equivalentes:
RAW conserva más campos que las tablas o el Parquet. Véase el inventario JSON
para otras tablas, MVs, límites y consumo real muestreado.

La duración del ETL nuevo fue 1.638,165 segundos sin equivaler a coste humano
ni energía eléctrica. El benchmark separado mide consultas sobre dos millones
EPA y documenta su preparación; sus cifras finales están en el informe A–N.
