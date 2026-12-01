# Evidencia S03: evolución temporal UTC

Fecha: **29 de noviembre de 2026**, America/Costa_Rica.
Ejecución: `s03-local-20261129`.
Repositorio: `habycr/smartcity-analytics-bases`.
Rama: `feature/sprint2-spark-consultas`.
Commit base real: `a9a8869a62dcbd5419e19a6ce96f22376f0989fa`.

## Estado inicial e integridad

La rama ya estaba seleccionada y coincidía con la referencia local
`origin/feature/sprint2-spark-consultas`. No había diferencias rastreadas ni
cambios staged. Había tres archivos ajenos sin seguimiento, conservados:

```text
docs/informe_sprint1/figuras/mongo_conciliacion.png
docs/informe_sprint1/figuras/mongo_planes.png
docs/informe_sprint1/figuras/mongo_validadores.png
```

No se encontraron `AGENTS.md` aplicables. Se revisaron los archivos Spark
existentes, los contratos MongoDB y PostgreSQL/MongoDB, `mongo/carga.py`,
el enunciado oficial y la división del sprint 2. `docs/contrato_sprint2.md`
no existía en esta rama. Se conservó la propuesta previa de integración,
sin convertirla en un acuerdo aprobado por el equipo.

Se tomó una instantánea SHA-256 de **114 archivos fuera del alcance**,
incluidos los módulos protegidos y las tres imágenes. Se comprobó que sus
contenidos seguían idénticos. La evidencia histórica `RESULTADOS.md` de S01
se conserva intacta. El worktree `smartcity-sprint1-defensa` no se utilizó.

## Entorno realmente utilizado

| Componente | Versión / configuración |
|---|---|
| Sistema | Ubuntu 24.04.2 LTS, x86_64 |
| Python | 3.12.3 |
| Intérprete aislado | `/tmp/smartcity-spark-venv/bin/python` |
| PySpark | 4.0.1 |
| Py4J | 0.10.9.9 |
| Java | Temurin OpenJDK 17.0.21+9 |
| JAVA_HOME | `/tmp/smartcity-jdk17` |
| Master | `local[2]` |
| Sesión temporal | UTC, TIMESTAMP_LTZ |
| ANSI | `true` |
| Shuffle | 2 particiones en las pruebas y el plan; CLI conserva la configuración predeterminada |
| Spark UI | Deshabilitada en las pruebas y el plan |

El entorno temporal de la sesión anterior ya no existía. Se recreó con las
versiones de `spark/requirements.txt`, sin modificar paquetes globales, la
`.venv` del sprint 1 ni sus dependencias. Java se descargó y extrajo en `/tmp`.
Las descargas y los sockets locales Java/Py4J se ejecutaron con autorización
del entorno. No hubo fallos ni bloqueos de pruebas en esta ejecución.

Preparación ejecutada, sin sudo:

```bash
python3 -m venv /tmp/smartcity-spark-venv
/tmp/smartcity-spark-venv/bin/python -m pip install --no-cache-dir -r spark/requirements.txt
curl --fail --location --retry 2 --silent --show-error \
  --output /tmp/smartcity-jdk17.tar.gz \
  'https://api.adoptium.net/v3/binary/version/jdk-17.0.21%2B9/linux/x64/jdk/hotspot/normal/eclipse'
mkdir -p /tmp/smartcity-jdk17
tar -xzf /tmp/smartcity-jdk17.tar.gz -C /tmp/smartcity-jdk17 --strip-components=1
```

SHA-256 del tar.gz Java:
`8b9b611d917e3dfd8419d3566b5949226f69b052fed7e109c1368add1dfe8711`.

## Datos utilizados

- JSONL existente: **8 lecturas**, prefijos `DEMO-`, todas `sintetico=true`,
  fuente `SIMULACION prueba unitaria S01 v1`. No se modificó.
- Fixture temporal nueva en memoria: **8 lecturas inventadas**, fuente
  `SIMULACION S03 A`, todas sintéticas; abarca diciembre de 2024, enero y
  febrero de 2025, y enero de 2026, con precisión de microsegundos.
- Fixture de dimensiones: **7 filas artificiales**, para separar zona, tipo,
  variable, unidad, fuente y naturaleza. Incluye una etiqueta `False` solo
  para probar su comportamiento; no es una observación real.
- Contraste SQL: unión de las dos fixtures nuevas, **15 filas** antes de filtros.
- Otros casos construyen entradas pequeñas específicas: vacío, una fila,
  duplicados, extremos decimales, nulos y dos temperaturas sintéticas.

SHA-256 del JSONL:
`0492558b5e325d445b5cfea6440c6d3814e6d65d8bd4eb27f618ad2126287b10`.
No se suman lecturas repetidas entre pruebas para aparentar mayor volumen.
Ningún caso acredita el millón de registros ni temperatura observada.

## Pruebas automatizadas y regresión

Variables utilizadas en todas las ejecuciones Spark desde la raíz:

```bash
export JAVA_HOME=/tmp/smartcity-jdk17
export PYSPARK_PYTHON=/tmp/smartcity-spark-venv/bin/python
export SPARK_LOCAL_IP=127.0.0.1
```

Comando ejecutado **antes** y **después** de implementar S03:

```bash
/tmp/smartcity-spark-venv/bin/python -m unittest discover \
  -s spark/pruebas -p 'test_*.py' -v
```

| Momento | Salida | PASS | FAIL | SKIP | BLOCKED | Código |
|---|---|---:|---:|---:|---:|---:|
| Antes, S01 sin cambios | `Ran 18 tests in 22.380s / OK` | 18 | 0 | 0 | 0 | 0 |
| Después, batería completa | `Ran 52 tests in 38.275s / OK` | 52 | 0 | 0 | 0 | 0 |

La batería final contiene las **18 pruebas S01 originales**, **31 pruebas
analíticas S03 con Spark real** y **3 pruebas de argumentos CLI**, estas
últimas antes de iniciar sesión. Los subcasos de `subTest` no se cuentan
como métodos adicionales. La CLI también se ejecutó realmente, como se
detalla abajo; no se sustituyó el motor analítico por mocks.

Cobertura aprobada de S03:

- Hora, día, mes, varias lecturas por período y cruces de día/mes/año.
- `[desde, hasta)`, microsegundos, límites independientes, offsets y datetime
  con zona, períodos parciales, fechas inválidas y rangos iguales/invertidos.
- Zona, variable, tipo de sensor, marcas real/sintético, filtros combinados
  y filtros sin coincidencias.
- Separación de variables, unidades, fuentes, tipos y naturaleza; temperatura
  únicamente en fixtures inventadas que la contienen.
- Promedio decimal, redondeo nativo, mínimos/máximos y extremos con signo.
- Duplicados que afectan conteo/promedio; vacío y una fila; esquema estable.
- Todas las columnas obligatorias, tipos incorrectos incluido TIMESTAMP_NTZ,
  nulos fuera de filtros y strings vacíos; parámetros inválidos antes de validar datos.
- Empates de cantidad, orden determinista, entrada física invertida y resultados
  iguales con una y tres particiones para las tres granularidades.
- Equivalencia exacta de esquema, valores y orden entre DataFrame API y SQL
  independiente con filtros, usando una vista temporal que se elimina al final.
- Configuración sin cambios y resultados S01 iguales antes/después de invocar S03.

Logs completos externos al repositorio:
`/tmp/smartcity-s03-baseline.log` y `/tmp/smartcity-s03-suite.log`.
Advertencias observadas: módulo incubador Java, biblioteca nativa Hadoop
no disponible (uso de clases Java) y `ResourceWarning` de sockets durante
`collect()` en PySpark. No se ocultaron. `pip` también avisó que su caché
global no era escribible; se utilizó instalación sin caché.

## Ejecuciones reales de CLI

Estos son los comandos ejecutados por el arnés temporal, con las variables
anteriores exportadas. Cada caso usó el mismo JSONL de ocho lecturas:

```bash
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S01
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --desde 2025-01-01T00:00:00Z --hasta 2025-01-02T00:00:00Z --zona-id DEMO-Z1 --datos sinteticos
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03 --granularidad hora
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03 --granularidad mes
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03 --granularidad dia --desde 2025-01-01T00:00:00Z --hasta 2025-01-02T00:00:00Z --zona-id DEMO-Z1 --variable pm25 --tipo-sensor particulas --datos sinteticos --limite 1
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03 --variable temperatura
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --granularidad dia
/tmp/smartcity-spark-venv/bin/python -m spark.cli --entrada spark/datos_muestra/lecturas_sinteticas.jsonl --formato jsonl --consulta S03 --desde 2025-01-01
```

| Caso, en el orden anterior | Resultado comprobado | Código real / esperado |
|---|---|---|
| S01 predeterminada | SA=3, SB=3, SC=2, en ese orden | 0 / 0 |
| S01 explícita | Misma tabla que la predeterminada | 0 / 0 |
| S01 filtrada | SA=2, SC=1 | 0 / 0 |
| S03 día predeterminado | 4 grupos, suma de conteos=8, todos sintéticos | 0 / 0 |
| S03 hora | 6 grupos, suma de conteos=8 | 0 / 0 |
| S03 mes | 3 grupos, suma de conteos=8; enero Z1 promedio=4.2441356000 | 0 / 0 |
| S03 filtros y límite 1 | Una fila; conteo=3, promedio=5.4068926667, min=-0.125000, max=12.345678 | 0 / 0 |
| S03 temperatura ausente | Esquema visible y cero filas | 0 / 0 |
| Parámetro S03 usado en S01 | Error `--granularidad requieren --consulta S03` | 2 / 2 |
| Fecha sin zona en S03 | Error que exige zona explícita | 2 / 2 |

**10 casos CLI comprobados:** ocho ejecuciones válidas y dos rechazos
esperados. Los códigos 2 de los casos negativos son aprobaciones de esos
controles, no fallos inesperados.

Salida diaria S03 comprobada (UTC; todas las filas son `particulas`, `pm25`,
`µg/m³`, fuente `SIMULACION prueba unitaria S01 v1`, `sintetico=true`):

| periodo_inicio | zona_id | cantidad_lecturas | valor_promedio | valor_minimo | valor_maximo |
|---|---|---:|---:|---:|---:|
| 2024-12-31 00:00:00 | DEMO-Z2 | 1 | 1.0000000000 | 1.000000 | 1.000000 |
| 2025-01-01 00:00:00 | DEMO-Z1 | 3 | 5.4068926667 | -0.125000 | 12.345678 |
| 2025-01-01 00:00:00 | DEMO-Z2 | 2 | 2.5000000000 | 2.000000 | 3.000000 |
| 2025-01-02 00:00:00 | DEMO-Z1 | 2 | 2.5000000000 | 0.000000 | 5.000000 |

Logs por caso: `/tmp/smartcity-s03-cli-<caso>.log`; códigos, duraciones y tablas
en `/tmp/smartcity-s03-cli-resultados.json`; log del arnés:
`/tmp/smartcity-s03-verificar-cli.log`. Son archivos temporales, fuera de Git.
Estas duraciones corresponden a validaciones locales, no a un benchmark.

## Plan y comprobaciones adicionales

Se ejecutó `resultado.explain(mode="formatted")` para S03 diaria sobre el
JSONL con sesión UTC, ANSI y dos particiones shuffle. Reproducción:

```bash
/tmp/smartcity-spark-venv/bin/python - <<'PY'
from pyspark.sql import SparkSession
from spark.entrada import leer_lecturas
from spark.consultas.S03 import evolucion_temporal
sesion = (SparkSession.builder.master("local[2]").appName("plan-S03")
          .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
          .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "true")
          .config("spark.sql.timestampType", "TIMESTAMP_LTZ").getOrCreate())
try:
    df = leer_lecturas(sesion, "spark/datos_muestra/lecturas_sinteticas.jsonl", "jsonl")
    evolucion_temporal(df).explain(mode="formatted")
finally:
    sesion.stop()
PY
```

Plan observado: Scan JSON → Project/date_trunc → HashAggregate parcial →
Exchange/hashpartitioning → HashAggregate final → Exchange/rangepartitioning
→ Sort, dentro de AdaptiveSparkPlan. Se comprobaron `partial_count`,
`partial_avg`, `partial_min` y `partial_max`; no hay `BatchEvalPython` ni
`ArrowEvalPython`. Es un plan local; no prueba distribución física multinodo.
Plan y esquema completos: `/tmp/smartcity-s03-plan.log`.

Comprobaciones ejecutadas con código 0:

```bash
/tmp/smartcity-spark-venv/bin/python -m compileall -q spark
/tmp/smartcity-spark-venv/bin/python -m pip check
/tmp/smartcity-spark-venv/bin/python -m spark.cli --help
git diff --check
```

`pip check`: `No broken requirements found`. Se revisaron diferencias,
archivos nuevos, UTF-8, espacios finales y correspondencia entre código,
documentación y resultados. Para el commit solo se agregan los seis archivos
de S03 autorizados; las imágenes ajenas permanecen sin seguimiento.

## Límites y pendientes

No se ejecutaron un millón de registros, HDFS/Hive, conectores, bases activas,
dashboard, benchmarks comparativos ni pruebas del sprint 1 contra servicios.
Quedan fuera de esta validación y no se declaran aprobados. No se descargaron
fuentes masivas ni se generaron datos supuestamente reales de temperatura.
La configuración, permisos y sockets locales usados aquí no prueban la
infraestructura final.

Edward debe entregar curated, calidad, snapshot, fuentes/unidades y marcas
validadas; Dylan debe confirmar HDFS y versiones; Fabio debe integrar series,
unidades, huecos, filtros, granularidad y metadatos de publicación.
Guía técnica y de defensa: [analisis_spark.md](../../docs/analisis_spark.md).
Siguiente bloque de Javier: S04, correlación con alineación temporal/geográfica
y cobertura suficiente; no se implementó en esta tarea.
