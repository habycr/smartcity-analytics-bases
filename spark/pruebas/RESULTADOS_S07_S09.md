# Evidencia del bloque B: S07 y S09

Fecha: 29 de noviembre de 2026, America/Costa_Rica.
Rama: `feature/sprint2-spark-consultas`.
Base del bloque: `3c8e55f2a2353ddce99fa269c7313773b1098c5e`.
Base de toda esta tarea: `9b221ea6c9cde1963a8253da5d61e5136c4535e7`.
Ejecución: `javier-bloque-b-20261129`.

## Entorno e integridad

Ubuntu 24.04.2 LTS x86_64, Python 3.12.3,
`/tmp/smartcity-spark-venv/bin/python`, PySpark 4.0.1, Py4J 0.10.9.9,
Temurin Java 17.0.21+9 en `/tmp/smartcity-jdk17`.
Sesiones de pruebas: `local[2]`, UTC, TIMESTAMP_LTZ, ANSI=true, shuffle=2,
UI deshabilitada. Se reutilizó el entorno aislado sin instalar dependencias.
No se modificó ningún paquete global ni la identidad Git.

El bloque A se confirmó antes de implementar B: 89 pruebas aprobadas y ocho
casos CLI verificados; su evidencia histórica se conserva intacta. Se tomaron
hashes de 123 archivos protegidos, incluyendo el código, pruebas, muestra y
evidencia del bloque A. Las tres imágenes ajenas siguen sin seguimiento.
No se trabajó en `sprint_1` ni en su worktree. El contrato Sprint 2 común sigue
sin existir: se utiliza la propuesta previa, sin afirmar aprobación del equipo.

## Datos y cálculos comprobados

- Muestras anteriores: 8 filas históricas S01 y 8 del bloque A, conservadas.
- Nueva muestra `anual_anomalias_sinteticas.jsonl`: **23 filas inventadas**,
  todas `sintetico=true`, IDs `DEMO-`. Doce observaciones de enero de 2025/2026
  de PM2.5/PM10, fuente `SIMULACION anual Javier v1`; once lecturas para
  anomalías en otra zona y fuente `SIMULACION anomalias Javier v1`.
- SHA-256 de la muestra nueva:
  `de7e94c781521a84d55efddfe48382262aaaced6e1eeef11bc084c862f324383`.
- Fixtures pequeñas en memoria para controles matemáticos, constantes,
  nulos, duplicados, cobertura, cambios de calendario y particiones. El
  caso de cobertura completa de un perfil horario usa 62 filas (31 por año).
  Las etiquetas False son artificiales para validar filtros, no datos reales.

S07 conserva las observaciones y calcula media decimal, desviación muestral
sobre diferencias centradas y Z-score double. Umbral inclusivo 3 y mínimo 3
por defecto; grupos constantes/insuficientes no se clasifican (NULL).
Control [-1,0,1]: media 0, s=1, Z=-1/0/1; umbral 1 clasifica ambos extremos.
Diez ceros y un 100 producen un candidato con Z=10/sqrt(11), aproximadamente
3.0151134458. No se generan alertas ni se eliminan filas.

S09 compara las mismas celdas mes/día/hora UTC y dimensiones en ambos años;
medias de celdas comunes con igual peso, sin mezclar unidades/fuentes/zonas.
Enero 2025=1/2/3 frente a enero 2026=2/4/6 produce medias 2 y 4, variación 2,
100%, solo tres celdas comunes: cobertura mensual 3/744 por año, estado parcial.
En perfil de hora 0 la cobertura es 3/31 de ese perfil. Un período ausente
conserva información de cobertura y valores comparados NULL.

## Pruebas y comandos

Desde la raíz se usaron:

```bash
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
```

La primera compilación de S07 detectó un paréntesis sin cerrar (código 1).
Se corrigió y se comprobó compileall con código 0 antes de iniciar pruebas;
no se atribuyó aprobación al intento de compilación fallido.

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_s0[79].py' -v
```

**33 pruebas focalizadas, OK, código 0, 79.246 s.** Log externo:
`/tmp/smartcity-bloque-b-focalizadas.log`.

Incluyen constantes, muestra insuficiente, atípico conocido, umbral inclusivo
y cercano, negativos, decimales de gran magnitud, grupos independientes,
fechas/filtros y duplicados en S07. S09 verifica enero/enero, meses y años
ausentes, coberturas desiguales, igual conteo con distinto soporte, perfiles
horarios, bisiesto, variaciones positivas/negativas/cero, denominador cero,
años iguales/invertidos/inválidos, unidades/fuentes/naturaleza, SQL independiente,
orden, particiones y esquemas. Los errores esperados se comprueban por motivo.

Validación integral ejecutada después de implementar el bloque:

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover -s spark/pruebas -p 'test_*.py' -v
```

**122 pruebas, OK, código 0, 245.997 s.** Log completo externo:
`/tmp/smartcity-bloque-b-completa.log`.

| Consulta / pruebas | Ejecutadas | PASS | FAIL | SKIP | BLOCKED |
|---|---:|---:|---:|---:|---:|
| S01 | 18 | 18 | 0 | 0 | 0 |
| S03 y sus argumentos CLI históricos | 34 | 34 | 0 | 0 | 0 |
| S04 y sus argumentos CLI | 20 | 20 | 0 | 0 | 0 |
| S06 | 17 | 17 | 0 | 0 | 0 |
| S07 | 14 | 14 | 0 | 0 | 0 |
| S09 y sus argumentos CLI | 19 | 19 | 0 | 0 | 0 |

Los conteos son métodos unittest; los subcasos de subTest no se suman como
pruebas independientes. Las 89 pruebas anteriores siguen aprobadas con las
33 nuevas. No hubo fallos funcionales ni pruebas bloqueadas en el bloque B.
Se verificaron los hashes de los 123 archivos protegidos: ningún cambio en
S01/S03, los módulos/pruebas/evidencia del bloque A ni las imágenes ajenas.

## CLI verificada sobre las seis consultas

El arnés `/tmp/smartcity-bloque-b-cli.py` ejecutó estos comandos con las
variables anteriores, comprobando código de salida y valores/mensaje esperado:

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S03 --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S04 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --variable-x pm25 --variable-y pm10
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S06 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --variable pm25 --ventana-periodos 3
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S07 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --zona-id DEMO-Z-ANOM --umbral-z 3
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --anio-base 2025 --anio-comparacion 2026 --zona-id DEMO-Z1 --variable pm25
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --anio-base 2025 --anio-comparacion 2026 --zona-id DEMO-Z1 --variable pm25 --perfil-anual hora
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --anio-base 2025 --anio-comparacion 2026 --zona-id DEMO-Z1 --variable pm25
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S07 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --umbral-z nan
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --anio-base 2025 --anio-comparacion 2026 --zona-id DEMO-Z1 --variable pm25 --granularidad dia
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S06 --entrada spark/datos_muestra/correlacion_tendencias_sinteticas.jsonl --formato jsonl --anio-base 2025
/tmp/smartcity-spark-venv/bin/python -m spark.cli --consulta S09 --entrada spark/datos_muestra/anual_anomalias_sinteticas.jsonl --formato jsonl --anio-base 2025 --anio-comparacion 2025
```

| Caso | Resultado verificado | Código real / esperado |
|---|---|---|
| S01 predeterminada | SA=3, SB=3, SC=2 | 0 / 0 |
| S03 | Cuatro grupos diarios; promedio Z1=5.4068926667 | 0 / 0 |
| S04 | Cuatro pares, Pearson=1 | 0 / 0 |
| S06 | Media móvil NULL,NULL,2,NULL | 0 / 0 |
| S07 | Once filas; solo el 100 es atípico; Z≈3.0151134458 | 0 / 0 |
| S09 mensual | Medias 2/4, variación 2 y 100%, tres celdas, estado parcial, cobertura 3/744 | 0 / 0 |
| S09 horario | Hora 0, mismas medias, cobertura 3/31 | 0 / 0 |
| S09 sin año comparado | Cobertura disponible, estado sin_anio_comparacion, variaciones NULL | 0 / 0 |
| Umbral NaN S07 | Mensaje exige numérico finito positivo | 2 / 2 |
| Granularidad S09 inaplicable | Mensaje indica consultas permitidas | 2 / 2 |
| Argumento anual en S06 | Mensaje exige consulta S09 | 2 / 2 |
| Años iguales | Mensaje exige base anterior al comparado | 2 / 2 |

**12 casos CLI aprobados:** ocho ejecuciones válidas y cuatro rechazos
verificados por su motivo, no solo por el código de error. Resultados,
comandos y duraciones: `/tmp/smartcity-B-cli-resultados.json`.
Logs por caso: `/tmp/smartcity-B-cli-<caso>.log`.

Se inspeccionaron planes y esquemas con `explain(mode="formatted")` sobre
la muestra de 23 filas: S07 con zona `DEMO-Z-ANOM`; S09 con años 2025/2026,
zona `DEMO-Z1`, variable `pm25` y perfil mensual. S07 mostró Scan/Filter,
ventanas de media/conteo y stddev_samp, Exchange y Sort. S09 mostró
HashAggregate parcial/final, joins internos de celdas y SortMergeJoin
FullOuter/LeftOuter de cobertura, Exchange y Sort. Sin BatchEvalPython ni
ArrowEvalPython. Planes completos: `/tmp/smartcity-B-plan-S07.log` y `...-S09.log`.
La agregación reduce las lecturas a celdas únicas antes del join, evitando
duplicación muchos-a-muchos. Persistencia y particionado se deben decidir
con la instantánea grande; no se infieren métricas de rendimiento de la muestra.

Comprobaciones adicionales ejecutadas con código 0:

```bash
/tmp/smartcity-spark-venv/bin/python -m compileall -q spark
/tmp/smartcity-spark-venv/bin/python -m pip check
/tmp/smartcity-spark-venv/bin/python -m spark.cli --help
git diff --check
```

`pip check`: `No broken requirements found`; ayuda incluye las seis consultas.

## Límites e integración

No se descargó un segundo año real. El máximo soporte probado es un perfil
horario completo artificial; no equivale a un año o mes completo de datos reales.
No se procesó un millón de registros ni se probó despliegue multinodo,
HDFS/Hive, conectores, dashboard ni benchmark global. Las duraciones de
validación no son un experimento de rendimiento comparativo.

La naturaleza real/sintética se conserva según las etiquetas del contrato,
sin inferir autenticidad; esto corresponde a Edward y sus manifiestos/calidad.
Dylan debe confirmar infraestructura, versiones, catálogos y rutas; Fabio,
publicación y representación de NULL, muestra mínima, perfiles y cobertura.
El mínimo de una celda en S09 es descriptivo y no acredita representatividad.
El umbral Z=3 no es normativo ni causal; con muestras internas de diez o menos
observaciones ni siquiera puede superar 3. Véase la guía para sus límites.

Guía de defensa, fórmulas y esquemas: [analisis_spark.md](../../docs/analisis_spark.md).
Se observaron las advertencias habituales de Java incubador, biblioteca Hadoop
nativa ausente y ResourceWarning de sockets; no se ocultaron. Los sockets
locales Spark se ejecutaron con autorización del entorno. Logs y planes están
en `/tmp` y no se incorporan a Git.
