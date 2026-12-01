# Defensa del componente de Dylan

Este guion describe el bloque Hadoop/Hive que corresponde a Dylan. El ETL común
y las fuentes pertenecen a Edward, las consultas Spark a Javier y el dashboard
a Fabio. La implementación se preparó con asistencia de Codex; no atribuir a
Dylan el código ni los resultados históricos de los demás integrantes.

## Guion de exposición

«Hadoop nos permite estudiar almacenamiento por bloques y tolerancia a la caída
de un nodo con datos del proyecto. HDFS administra archivos mediante un NameNode,
que conoce sus nombres y ubicaciones, y DataNodes que guardan y entregan bloques.
Un directorio local ordinario no ofrece ese protocolo, registro de nodos ni
replicación administrada. Aquí las lecturas llegan mediante `hdfs://` y verificamos
qué nodos guardan cada bloque.»

«Configuramos dos DataNodes con UUID y volúmenes distintos. Solicitamos dos
réplicas, pero también comprobamos dos ubicaciones reales con fsck. Al detener
un DataNode, el otro conserva una copia legible. Después lo recuperamos y
comprobamos las dos réplicas. Eso demuestra disponibilidad ante caída de un
proceso/contenedor; ambos están en la misma computadora, por lo que perder el
host o el disco sigue siendo un fallo común. El NameNode único tampoco tiene HA.»

«Hive añade tablas y consultas SQL a los archivos HDFS. El metastore guarda sus
esquemas y ubicaciones; no contiene las 500 000 mediciones. HiveServer2 recibe
JDBC de DBeaver y ejecuta HiveQL. En este equipo elegimos MapReduce local para
contener el consumo de memoria. El almacenamiento tiene dos nodos lógicos; el
cómputo Hive no está distribuido mediante YARN. Spark es otro motor: Javier
mantiene sus DataFrames y sus consultas, que pueden leer el mismo Parquet HDFS.»

«RAW conserva lo recibido, CURATED valida el contrato y conserva tipos exactos,
y ANALYTICS organiza resultados por motor. Preservamos IDs, UTC, fuente,
naturaleza y decimales. Ante un ID duplicado o campo obligatorio nulo rechazamos
la publicación y guardamos el diagnóstico. No borramos lecturas para obtener
conteos convenientes ni juntamos exportaciones equivalentes de Mongo y PostgreSQL.»

«H01 cuenta mediciones por sensor y procedencia; H02 elige el sensor más activo
con desempate por ID; H03 promedia temperatura separando unidades; H04 cuenta
eventos explícitos por zona; H05 presenta actividad diaria UTC. Cada consulta
se ejecuta en Hive y se contrasta con una referencia independiente. La muestra
conocida controla empates, °C/°F y límites temporales.»

«Usamos 500 000 lecturas existentes etiquetadas EPA AQS 2025, RAW de más de
223 MB, con pm25 y pm10. Eso no incluye temperatura real. Los diez eventos del
snapshot son DEMO, y las 100 filas PostgreSQL disponibles también son DEMO.
La muestra de doce lecturas prueba semántica; no demuestra una segunda fuente
real ni sustituye la validación de un millón de Spark. La matriz de pruebas
indica exactamente qué backend ejecutó cada comprobación.»

## Demostración en vivo (8–10 minutos)

1. Mostrar `compose.yaml` y los cinco servicios. Ejecutar
   `python -m hadoop.cluster verificar`; distinguir nodos vivos de contenedores
   simplemente creados. Si solo está activo el backend nativo, decirlo antes de
   empezar y no presentarlo como Docker.
2. Abrir http://127.0.0.1:9870/ y mostrar dos DataNodes. Listar el snapshot EPA y
   mostrar tamaños con `hdfs dfs -du`; explicar tamaño lógico frente a réplicas.
3. Ejecutar `python -m hadoop.cluster hdfs fsck
   /smartcity/raw/mediciones/epa_integracion_20261201 -files -blocks -locations`.
   Identificar dos ubicaciones en cada bloque, no limitarse al valor de config.
4. Mostrar en evidencia `original.txt`, `recuperado.txt`, sus SHA-256, y comandos
   mkdir/put/ls/cat/get/rm de la prueba. El rm solo afecta ese archivo propio.
5. Ejecutar H01–H05 desde DBeaver con SQL expandido según la guía. Comparar
   H03 fixture (15 °C y 59 °F) con H03 EPA vacío: explicar la ausencia de fuente.
6. Mostrar la prueba de caída/recuperación y reinicio. Si se repite en vivo,
   avisar al equipo porque interrumpe **este** stack; ejecutar la suite completa
   sobre el snapshot de muestra, no apagar contenedores ajenos manualmente.
7. Mostrar el JSON Spark con ruta `hdfs://`, 500000 filas y coincidencia de S01,
   y el manifiesto que distingue lecturas observadas de eventos DEMO.
8. Cerrar indicando límites y acuerdos pendientes, sin afirmar prueba en dos
   hosts físicos ni conexión gráfica que todavía no se haya revisado en persona.

## Preguntas probables

- **¿Por qué un RAW grande y un Parquet pequeño?** Compresión y representación
  columnar: ambos contienen la misma población verificada, con distinto formato.
- **¿Replicar es respaldar?** No: replica errores/borrados y comparte el host.
  Se necesitan respaldos del NameNode, datos y catálogo para recuperación duradera.
- **¿Qué pasa al reiniciar?** Los volúmenes retienen NN, bloques y Derby. Se prueba
  el mismo conteo y catálogo; nunca se reformatea un NameNode existente.
- **¿Puede faltar un día en H05?** Sí: falta de fila significa ausencia de lecturas,
  no un cero medido ni prueba concluyente de caída del sensor.
- **¿Por qué no convertir °F a °C?** La conversión corresponde a un ETL acordado;
  aquí no se modifica el significado de la entrada.
- **¿Cumple todo el proyecto?** Este bloque acredita solo lo comprobado en su
  matriz. Dos fuentes reales independientes, temperatura real, eventos observados,
  dashboard y requisitos de rendimiento global deben defenderse con sus evidencias.
