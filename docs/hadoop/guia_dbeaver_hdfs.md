# Comprobación personal: DBeaver, HDFS y VS Code

Primero iniciar el stack siguiendo [README](../../hadoop/README.md), cargar un
snapshot y crear sus tablas. Mantener esta sesión de variables o volver a
exportar `SMARTCITY_BACKEND`, `SMARTCITY_PROJECT` y `SMARTCITY_EVIDENCIA`.
No mezclar backend nativo y Compose en los mismos puertos.

Para revisar **esta ejecución ya cargada** desde la sesión actual de VS Code,
sin reconstruir ni volver a publicar snapshots:

```bash
cd /home/javier/Documentos/GitHub/smartcity-analytics-bases
source /tmp/smartcity-hadoop-a904ddb_/venv/bin/activate
export SMARTCITY_BACKEND=compose
export SMARTCITY_PROJECT=smartcity_hadoop_s2
export SMARTCITY_EVIDENCIA="$HOME/Documentos/SmartCity_Evidencias_Sprint2_Hadoop/ejecucion_20261201T063110Z"
sg docker -c 'python -m hadoop.cluster verificar'
sg docker -c 'python -m hadoop.hive H01 --snapshot-id epa_integracion_20261201'
```

Ese venv pertenece al diagnóstico actual y está en `/tmp`; después de reiniciar
Ubuntu puede ser necesario crear `.venv-hadoop` siguiendo el README. Los datos
HDFS/metastore están en volúmenes Docker y los snapshots/evidencias en Documentos.
No dependen de que sobreviva el entorno Python temporal.

## DBeaver Community

1. Nueva conexión → Apache Hive. Si el asistente ofrece un controlador anterior,
   edite el controlador de esta conexión y use el artefacto oficial
   `org.apache.hive:hive-jdbc:4.0.1:standalone`. No mezcle versiones de jars.
2. Driver class: `org.apache.hive.jdbc.HiveDriver`.
3. Host `127.0.0.1`, puerto `10000`, database `smartcity_fixture_hadoop_v1`.
   URL: `jdbc:hive2://127.0.0.1:10000/smartcity_fixture_hadoop_v1;auth=noSasl`.
4. Autenticación de laboratorio NOSASL (URL `;auth=noSasl`), usuario `hive`, contraseña vacía. Sin
   Kerberos/SSL/HTTP transport. Los puertos están limitados a loopback; no es una
   configuración de autenticación para producción.
5. Test Connection; abrir editor SQL asociado a esta conexión y ejecutar:

```sql
SHOW DATABASES;
SHOW TABLES IN smartcity_fixture_hadoop_v1;
DESCRIBE FORMATTED smartcity_fixture_hadoop_v1.lecturas;
SELECT COUNT(*) FROM smartcity_fixture_hadoop_v1.lecturas;
SELECT COUNT(*) FROM smartcity_fixture_hadoop_v1.eventos;
SELECT MIN(valor),MAX(valor) FROM smartcity_fixture_hadoop_v1.lecturas;
```

Esperado: tablas lecturas/eventos; ubicación `hdfs://namenode:8020/smartcity/curated/...`
en Compose; 12 lecturas, 3 eventos, extremos -0.125000 y 68.000000. El modo nativo
muestra `hdfs://127.0.0.1:8020`. Para EPA cambiar de base a
`smartcity_epa_integracion_20261201`; conteos 500000 y 10, según manifiesto.

Los archivos SQL del repositorio usan variables Beeline. Genere una versión con
valores expandidos para DBeaver (sin ejecutar ni declarar PASS):

```bash
python -m hadoop.hive H01 --snapshot-id fixture_hadoop_v1 --solo-sql \
  --salida "$SMARTCITY_EVIDENCIA/H01-dbeaver.sql"
python -m hadoop.hive H03 --snapshot-id fixture_hadoop_v1 --solo-sql \
  --salida "$SMARTCITY_EVIDENCIA/H03-dbeaver.sql"
```

Abrir esos archivos y ejecutar en la conexión Hive. Repetir con H02/H04/H05 y
comparar con [resultados conocidos](consultas_hive.md). No ejecutar DDL de
`esquema.sql` sobre una base ya creada; las consultas son suficientes para la
revisión gráfica. No seleccione una conexión PostgreSQL por tener el mismo ID.

Ya se generaron diez archivos listos para abrir en
`$SMARTCITY_EVIDENCIA/hive/dbeaver/`: `H01-fixture.sql` … `H05-fixture.sql` y
`H01-epa.sql` … `H05-epa.sql`. Esa generación por sí sola no acredita ejecución;
las pruebas Hive guardan los resultados correspondientes por separado.

El jar descargado para esta entrega está fuera del repositorio:
`~/Documentos/SmartCity_Evidencias_Sprint2_Hadoop/ejecucion_20261201T063110Z/hive/hive-jdbc-4.0.1-standalone.jar`.
SHA-256: `5d74bb0130aae6a8a2fad9cf5ffa1608974a55f1013464334490f7e06311959e`.
Se verificó conexión JDBC real usando este jar y el JRE instalado de DBeaver
25.0.5.1. Esto no afirma haber abierto ni guardado una conexión en su workspace.
La prueba personal de la interfaz queda para Javier/Dylan.

Para repetir esa comprobación de controlador sin tocar preferencias de DBeaver:

```bash
python -m pip install -r hadoop/requirements-spark.txt
python -m hadoop.probar_jdbc --java /usr/share/dbeaver-ce/jre/bin/java \
  --driver "$SMARTCITY_EVIDENCIA/hive/hive-jdbc-4.0.1-standalone.jar" \
  --snapshot-id fixture_hadoop_v1 --cantidad 12 \
  --salida "$SMARTCITY_EVIDENCIA/jdbc-personal.json"
```

Referencia del cliente: [Apache Hive en DBeaver](https://dbeaver.com/docs/dbeaver/Apache-Hive/).
Si falla: comprobar `SHOW DATABASES` por Beeline, puerto 10000, estado de HS2 y
metastore, logs de operación y versiones del driver. No deshabilitar verificaciones
de Hive ni modificar roles PostgreSQL para resolver una conexión Hive.

## Navegador: NameNode

Abrir **http://127.0.0.1:9870/**. Revisar Overview, Datanodes (dos vivos), bloques
perdidos/corruptos, y Utilities → Browse the file system:

```text
/smartcity/raw/mediciones/epa_integracion_20261201
/smartcity/curated/mediciones/epa_integracion_20261201
/smartcity/curated/eventos/fixture_hadoop_v1
/smartcity/metadata
```

La interfaz usa WebHDFS para listar. En Docker, abrir/descargar contenido puede
redirigir al hostname/IP privado de un DataNode, inaccesible desde algunos hosts.
La lista de archivos y la página del NameNode siguen disponibles; para descargar
use el cliente `hadoop.cluster` desde el contenedor y compare SHA-256. No cambie
`/etc/hosts` ni publique puertos adicionales para disimular esa limitación.
HiveServer2 ofrece además http://127.0.0.1:10002/ para diagnóstico.

Una respuesta HTTP 200 y un listado JSON guardado acreditan el endpoint; no son
capturas de pantalla ni una revisión visual inventada.

## VS Code

Abrir la raíz del repositorio, seleccionar `.venv-hadoop/bin/python` o el entorno
aislado de esta ejecución, y usar terminal bash desde esa raíz. Revisar
`hadoop/compose.yaml`, `hadoop/config/`, `hadoop/hive/consultas/` y las pruebas.
Abrir fuera del workspace las evidencias y TSV; no arrastrar datasets masivos a
Git. No se instala ninguna extensión ni se cambia `.vscode` automáticamente.

```bash
python -m unittest discover -s hadoop/pruebas -p 'test_*.py' -v
python -m hadoop.cluster verificar
python -m hadoop.hive H05 --snapshot-id fixture_hadoop_v1
git status --short --branch
```

Antes de push/PR, Javier y Dylan pueden guardar sus capturas reales de conexión,
resultados H01–H05 y dos DataNodes dentro de la carpeta externa de evidencias.

La conexión NOSASL corresponde a la corrección de compatibilidad con el
transporte original de Fabio posterior al PR #6. La URL previa sin
`auth=noSasl` usaba SASL `NONE`; debe actualizarse en DBeaver. No se modifica
el workspace de DBeaver automáticamente. Los SQL expandidos por `--solo-sql`
siguen siendo ejecutables; para ejecutar plantillas `hivevar` directamente,
activar `SET hive.variable.substitute=true` solo en esa sesión de confianza.
El dashboard conserva la sustitución desactivada para que `${...}` dentro de
un filtro permanezca como texto literal.
