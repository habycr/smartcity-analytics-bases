# H01–H05: consultas, semántica y controles

Entradas: las tablas EXTERNAL `smartcity_<snapshot_id>.lecturas` y `.eventos`
definidas en `hadoop/hive/esquema.sql`, Parquet real bajo HDFS. El catálogo queda
en el metastore remoto; no se importan filas a Derby. `external.table.purge=false`.
Cada snapshot crea una base nueva y falla si ya existe: no borra otras tablas.

Las lecturas conservan los 10 campos canónicos Spark y añaden coordenadas
opcionales; eventos es una entidad distinta. Tipos: IDs/textos STRING, valor
DECIMAL(18,6), coordenadas DECIMAL(9,6), fecha TIMESTAMP interpretada en UTC,
sintetico BOOLEAN. Véase [contrato](integracion_sprint2.md).

## Definiciones

| Consulta | Resultado y orden | Unidad de análisis |
|---|---|---|
| H01 | sensor_id, fuente, sintetico, cantidad_mediciones; cantidad DESC, sensor/fuente/naturaleza ASC | Conteo de filas por sensor y procedencia |
| H02 | sensor_id, cantidad_mediciones, cantidad_fuentes, cantidad_sinteticas, cantidad_observadas; un ganador por cantidad DESC e ID ASC | Todas las lecturas del sensor tras filtros |
| H03 | unidad, fuente, sintetico, cantidad_mediciones, temperatura_promedio; unidad/fuente/naturaleza ASC | AVG de valor donde variable=`temperatura` |
| H04 | zona_id, fuente, sintetico, cantidad_eventos; cantidad DESC, zona/fuente/naturaleza ASC | Eventos explícitos por zona |
| H05 | sensor_id, periodo_utc DATE, fuente, sintetico, cantidad_mediciones; día/sensor/fuente/naturaleza ASC | Actividad diaria UTC de cada sensor |

H01 separa procedencia/naturaleza; sumar sus grupos por sensor permite comparar
con S01 de Javier. H02 agrega fuentes pero expone su número y los conteos por
naturaleza, sin ocultar la mezcla. H03 no combina °C y °F ni convierte unidades
automáticamente. No interpreta `pm25` o `demo_temperatura` como `temperatura`.
H04 no transforma lecturas en eventos. H05 mide actividad, no promedio de valores
incompatibles ni disponibilidad continua; un día sin lecturas no aparece como cero.

Todas admiten filtros combinados por AND:

- `--desde`: instante inclusivo; `--hasta`: instante exclusivo, intervalo `[desde,hasta)`.
- Fechas requieren Z u offset explícito; se normalizan a UTC. Sin un extremo,
  ese límite no se aplica. Dos límites requieren desde < hasta.
- `--zona-id`: igualdad exacta, no búsqueda parcial ni conversión numérica.
- `--sintetico true|false`: booleano exacto. Omitido incluye ambos valores.

Las consultas cuentan filas; las lecturas no se deduplican por sensor/tiempo.
El publicador rechaza IDs duplicados y nulos requeridos. Repeticiones de clave
natural exigen una decisión explícita registrada en el manifiesto; si se aceptan,
**todas cuentan**. Campos opcionales nulos no afectan COUNT(*). Entrada vacía o
filtro sin coincidencias produce cero filas (incluido H02), no un sensor ficticio.

## Muestra conocida

`hadoop/datos_muestra/lecturas.jsonl`: 12 filas sintéticas; ocho reproducen la
muestra del Spark existente y cuatro aportan temperaturas de control.
`eventos.jsonl`: 3 eventos sintéticos. No acreditan volumen ni fuente real.

| Consulta | Resultado esperado de control |
|---|---|
| H01 | Cantidades 3, 3, 2, 2, 2; empate de 3: DEMO-SA antes de DEMO-SB |
| H02 | DEMO-SA, 3 lecturas; 1 fuente, 3 sintéticas, 0 observadas |
| H03 | °C: 2 lecturas, promedio 15; °F: 2 lecturas, promedio 59 |
| H04 | DEMO-Z1: 2 eventos; DEMO-Z2: 1 evento |
| H05 | 9 grupos diarios; [2025-01-01,2025-01-02) suma 8 lecturas en 5 grupos |

`hadoop/referencia.py` lee Parquet por lotes de 4096 con Arrow, suma grupos con
Counter y Decimal y no ejecuta SQL/Hive. La prueba compara filas, tipos, orden y
valores contra Beeline. AVG se compara como decimal a escala 10, compatible con
AVG(DECIMAL(18,6)) de Hive. Los controles conocidos anteriores evitan depender
solamente de que dos implementaciones coincidan entre sí.

## Ejecutar y entregar a Fabio

```bash
python -m hadoop.hive H01 --snapshot-id fixture_hadoop_v1
python -m hadoop.hive H02 --snapshot-id fixture_hadoop_v1
python -m hadoop.hive H03 --snapshot-id fixture_hadoop_v1
python -m hadoop.hive H04 --snapshot-id fixture_hadoop_v1
python -m hadoop.hive H05 --snapshot-id fixture_hadoop_v1
python -m hadoop.hive H05 --snapshot-id fixture_hadoop_v1 --sintetico true \
  --salida "$SMARTCITY_EVIDENCIA/H05-fixture.tsv"
# SQL portable para abrir en DBeaver; esto NO ejecuta la consulta:
python -m hadoop.hive H05 --snapshot-id fixture_hadoop_v1 --solo-sql \
  --salida "$SMARTCITY_EVIDENCIA/H05-fixture.sql"
```

TSV UTF-8 sin cabecera, columnas en el orden documentado, booleanos `true/false`,
decimales como texto exacto y fechas ISO. Cada archivo de salida debe ser nuevo.
Acompañar TSV con manifiesto del snapshot, consulta/filtros y resultados de prueba.
Fabio debe mostrar fuente, naturaleza, unidad y fecha del snapshot. No presentar
eventos DEMO como incidentes observados ni resultados vacíos como mediciones cero.
