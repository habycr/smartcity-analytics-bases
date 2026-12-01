# Validación local de PostgreSQL Sprint 2

Integración: Javier Hernández, 2026-11-30. Implementación recibida: **Dylan Guerrero
González**, `sprint2_postgres_dylan.zip`. Validación funcional local aprobada sobre
PostgreSQL 16.15; permisos de aplicación y prueba con volumen EPA pendientes.
No equivale a aprobación de equipo ni despliegue Azure.

## A. Entorno y evidencia

- Ubuntu 24.04.2; cliente y servidor PostgreSQL **16.15**, `server_version_num=160015`.
  Binarios existentes en `/usr/lib/postgresql/16/bin`; no se instaló software.
- Usuario del sistema y propietario del clúster privado: `javier`. La sesión SQL
  usa el rol bootstrap `javier` superusuario **solo en este clúster nuevo**.
  No se crearon ni alteraron roles del clúster del sistema.
- Datos del clúster: `/tmp/smartcity-dylan-s2-9p1f6ir5/pgdata`.
  Socket: `/tmp/smartcity-dylan-s2-9p1f6ir5/socket`, puerto local `55432`,
  `listen_addresses=''`, directorio/socket privados. `inet_server_addr()` es NULL.
  Autenticación local trust limitada por directorios 0700; conexiones TCP rechazadas.
- Bases nuevas: `smartcity_dylan_s2_vacia`, `smartcity_dylan_s2_muestra` y
  `smartcity_dylan_s2_restaurada`. Se verificó ausencia antes de crearlas.
  El servicio existente `16/main` en 5432 estaba detenido y no se inició.
- Clúster privado detenido al terminar; respaldos y evidencia conservados fuera de Git.
  El directorio `/tmp` puede desaparecer al reiniciar: los dumps persistentes son
  la vía de recuperación. No se borraron bases ni archivos existentes.

Directorio de esta ejecución (en adelante **E**):

```text
/home/javier/Documentos/SmartCity_Evidencias_Sprint2_Dylan_Postgres/ejecucion_wco361go
```

Contiene `entorno/`, `pre_migracion/`, `instalacion/`, `pruebas/`, `regresiones/`,
`post_migracion/` y `respaldos/`. `entorno/ejecuciones.jsonl` registra comandos
reales como argumentos, salida, duración y código de terminación; los `.log`
conservan stdout/stderr. No se consultaron ni registraron contraseñas. El auxiliar
de orquestación está fuera del repositorio, en el directorio temporal de la sesión.

## B. Estado inicial, paquete y discrepancias

Árbol inicialmente limpio, sin staged ni archivos ajenos. No se encontró `AGENTS.md`
aplicable. Rama anterior `feature/sprint2-spark-consultas`, SHA
`75610f18366327cead24e9b877a3aefa42be354b`; no se modificó esa referencia.
Después de `git fetch origin development`, `origin/development` era
`eb32558fa912ef16e53a2b419e096d34aedd883d`. Se verificó que la rama propuesta no
existía local ni remotamente y se creó `feature/sprint2-postgres-mejoras` desde ese
SHA. No se actualizó la rama local `development` ni se tocó el worktree `sprint_1`.

ZIP recibido: `/home/javier/Escritorio/sprint2_postgres_dylan.zip`.

```text
SHA-256 esperado y observado:
75690e8cb2896579b4484d8b4396eea325de52c00c9a6c6fd3ca4ddd53587595
```

Se inspeccionaron las siete entradas antes de copiar: ninguna ruta absoluta,
traversal, enlace o archivo extra; destinos inicialmente ausentes. El ZIP original
y el traspaso no se modificaron. `entorno/paquete.json` y
`pre_migracion/archivos_incorporados.json` conservan el inventario y hashes.

El traspaso describe ocho tablas; `01_schema.sql` tiene **nueve**, incluyendo
`historial_estado_sensor`, con **9 PK y 7 FK**. Documentos históricos que dicen
8/8/6 y 18 pruebas están desactualizados respecto al DDL y a las **32** pruebas
actuales. No se reescribieron esos archivos protegidos. Después de la migración
hay 10 tablas, 10 PK, las mismas 7 FK, seis vistas ordinarias y dos materializadas.
Son cinco definiciones de vistas del paquete: una reemplaza el resumen existente.

El traspaso sugiere `pull`, PR y continuación en Azure: no se ejecutaron porque
prevalece el alcance de esta solicitud. La lectura del enunciado oficial confirma
que esta muestra no acredita los mínimos del proyecto: 100.000 filas PostgreSQL,
500.000 documentos MongoDB y 1.000.000 filas procesadas con Spark. Las 500.000 filas
EPA mencionadas en el contrato son evidencia histórica ajena a esta ejecución.

## C. Instalación y conservación

En ambas bases se ejecutaron, antes de migrar, el DDL original, el verificador
histórico y las 32 pruebas de integridad. Solo en la base de muestra se ejecutaron
`02_seed.sql`, `03_indices.sql` y el refresco de la MV histórica. Es una base
descartable nueva: **no** se cargó seed sobre una base real.

Antes de instalar se obtuvieron conteos, huellas MD5 del JSONB de cada fila ordenado,
definiciones de restricciones y catálogo de objetos; se compararon nuevamente al
final. Las huellas son controles de conservación, no firmas criptográficas.

| Tabla original | Vacía antes/después | Muestra antes/después |
|---|---:|---:|
| ubicacion | 0 / 0 | 5 / 5 |
| categoria_sensor | 0 / 0 | 2 / 2 |
| tipo_sensor | 0 / 0 | 3 / 3 |
| organismo_responsable | 0 / 0 | 3 / 3 |
| usuario | 0 / 0 | 5 / 5 |
| variable_medicion | 0 / 0 | 3 / 3 |
| sensor | 0 / 0 | 10 / 10 |
| medicion | 0 / 0 | 100 / 100 |
| historial_estado_sensor | 0 / 0 | 0 / 0 |

Auditoría al final: **0 filas** en ambas bases. Coinciden todas las huellas de filas
y las definiciones exactas de las restricciones originales antes/después de migrar.
No se desactivaron triggers, FK ni `session_replication_role`.

El instalador original completó 04 → 05 → 07 → 08 con salida **0** en ambas bases.
Dos ejecuciones posteriores completas por base también terminaron en 0, sin cambiar
datos, catálogo de vistas, índices, triggers, funciones o secuencias respecto al
estado inmediatamente previo a reinstalar. No hay atomicidad entre archivos:
un fallo en 08 deja confirmados los archivos anteriores. Respaldar y revisar
catálogo antes de reintentar; no sustituir objetos incompatibles destructivamente.

`verificar_esquema.sql` se ejecuta **antes**: esperar nueve tablas después sería
incorrecto. `verificar_sprint2.sql` comprueba el contrato extendido sin escribir.
Un caso negativo renombró una columna de la MV dentro de BEGIN: el verificador
rechazó el contrato, psql salió 3 y la desconexión revirtió la alteración. El mismo
verificador pasó inmediatamente después. No se reemplazó la MV por una definición
inventada. La comparación estructural no prueba equivalencia de cualquier SQL con
las mismas columnas: por eso también se contrasta su contenido con SQL directo.

## D. Pruebas y resultados reales

Cada ejecución positiva SQL usa `psql -X -w -v ON_ERROR_STOP=1` con socket/puerto/rol
explícitos y variables PG heredadas eliminadas. Salida 0 es necesaria junto con las
aserciones; no se toma un NOTICE esperado del traspaso como prueba de ejecución.

| Prueba | Resultado real | Código | Evidencia relativa a E |
|---|---|---:|---|
| Verificador histórico antes, dos bases | PASS, 9/9/7 | 0 × 2 | `pre_migracion/*-verificador-historico.log` |
| Integridad histórica antes, ambas vacías | PASS, 32 × 2 casos | 0 × 2 | `pre_migracion/*-integridad-32.log` |
| Instalación original, ambas bases | PASS, cuatro archivos por base | 0 × 2 | `instalacion/*-instalacion-original.log` |
| Prueba intacta del ZIP, vacía | **FAIL original**, FK historial | **3** | `pruebas/prueba-original-fk.log` |
| Prueba corregida, ambas bases | PASS | 0 × 2 | `pruebas/*-prueba-corregida.log` |
| Verificador extendido, ambas bases | PASS, 10/10/7 y contratos | 0 × 2 | `pruebas/*-verificador-extendido-final.log` |
| Casos adicionales finales | PASS, **46 × 2 = 92 aserciones** | 0 × 2 | `pruebas/*-adicionales-final.log` |
| Integridad histórica tras migrar, vacía | PASS, 32 casos | 0 | `pruebas/*-integridad-32-posterior.log` |
| Reinstalar dos veces por base | PASS, catálogo/datos sin cambios | 0 × 4 | `instalacion/*-reinstalar-*.log` |
| Q01–Q10 y C01–C05, antes/después | PASS, 30 comparaciones exactas | 0 × 60 ejecuciones | `regresiones/` |
| Rechazo del contrato incompatible | PASS negativo; rollback confirmado | 3 esperado, luego 0 | `pruebas/verificador-rechaza-esquema-incompatible.log` |
| Dumps previos y `pg_restore -l` | PASS, dos respaldos legibles | 0 | `respaldos/*-listado.log` |
| Restauración real del dump poblado | PASS, filas y PK/FK idénticas | 0 | `respaldos/*-restauracion.log` |
| Comparador textual tras restaurar | FAIL inicial del auxiliar, explicación en E | 1 Python | `respaldos/comparador-inicial-restauracion.txt` |
| CHECK restaurados, equivalencia de casos | PASS, tres diferencias de casts documentadas | 0 × 3 | `respaldos/equivalencia-*.log` |
| Rol real de aplicación | **BLOCKED**, ninguno disponible/autorizado | — | `entorno/permisos-auditoria.log` |
| Copia EPA a escala real / rendimiento | **BLOCKED**, copia local no disponible | — | `entorno/`, estado del servicio |
| Integridad histórica en muestra ya poblada | SKIP deliberado: exige nueve tablas vacías | — | cabecera de `pruebas_integridad.sql` |
| Azure, HDFS, dashboard y benchmark | Fuera de alcance; no ejecutados | — | sin afirmación de validación |

Los 46 casos están enumerados en la salida del SQL adicional. Verifican:
cardinalidad, relaciones del catálogo, ubicación vacía, sensor sin lecturas,
identificadores, coordenadas, separación PM2.5/PM10 y unidades, valores exactos,
duplicados naturales, fuentes y NULL, UTC con sesión Pacific/Auckland, agregación
directa mediante `EXCEPT ALL` en ambas direcciones, ambos refrescos, dato obsoleto
antes del refresco, fechas, no finitos, fuentes inválidas y auditoría/historial.
Todas las filas propias de estas pruebas son artificiales, incluidas las que usan
la etiqueta EPA para comprobar el CASE de clasificación; no son lecturas EPA reales.

Q/C se ejecutaron intactas. En la base vacía, C05 requiere población de la MV
histórica: se ejecutó como `BEGIN; REFRESH ...; <C05 original>; ROLLBACK;` antes y
después, conservando su estado inicial no poblado. En la muestra, la MV histórica
permanece poblada con tres filas. No se ejecutó CONCURRENTLY sobre una MV no poblada.

## E. Fallos, correcciones y regresión

| Archivo/componente | Error | Causa | Corrección | Prueba posterior |
|---|---|---|---|---|
| `pruebas_sprint2.sql` original | 23503 al borrar sensor | `trg_cambio_estado_sensor` deja FK RESTRICT desde historial | Verificar único historial activo→inactivo y rechazo por `fk_historial_sensor`; borrar solo ese historial propio antes del sensor | Ambas bases salida 0; auditoría sensor y medición correcta; rollback |
| Comparador externo del respaldo | AssertionError tras restaurar | Tres CHECK pasan de cast sobre ARRAY a casts por elemento en `pg_get_constraintdef` | Separar conservación de filas/PK/FK de representación textual de CHECK; registrar diferencias y evaluar ambos predicados con NULL, activo, inactivo, otro y vacío | Filas idénticas, mismos nombres/tipos, PK/FK idénticas; tres equivalencias true y verificador histórico PASS |

No se modificaron los cinco scripts de implementación/instalación de Dylan.
Además de la corrección de prueba se amplió su documentación y se añadieron
verificador, pruebas adicionales y este informe. `pre_migracion/archivos_git_sha256.json`
contiene los hashes de los **107 archivos rastreados de la base**: todos se conservan.
La copia inicial de los siete archivos concluyó, pero el auxiliar no pudo escribir
evidencia externa sin escalación; se verificaron las copias y se registró la
evidencia con el permiso del sandbox. No se descartó trabajo ni se repitió una
extracción sobre archivos modificados.

## F. Vistas, materializada y exportación

| Vista | Columnas, en orden | Filas vacía/muestra | Comprobación |
|---|---|---:|---|
| `vw_resumen_sensores_ubicacion` | id_ubicacion, nombre_zona, distrito, cantidad_sensores, sensores_activos, sensores_inactivos | 0 / 5 | Mismo contrato original; conteos BIGINT, zona sin sensor da ceros |
| `vw_catalogo_sensores` | id_sensor, nombre_sensor, tipo_sensor, nombre_categoria, fecha_instalacion, estado, id_ubicacion, nombre_zona, distrito, latitud, longitud, id_organismo, organismo, responsable | 0 / 10 | Una fila por sensor; joins por PK/FK; NULL responsable permitido |
| `vw_mediciones_detalle` | id_medicion, id_sensor, id_ubicacion, tipo_sensor, variable, unidad, valor, fecha_utc, fuente, latitud, longitud | 0 / 100 | Una fila por lectura; se conserva además `vw_mediciones_detalladas` histórica |
| `vw_actividad_sensores` | id_sensor, nombre_sensor, id_ubicacion, estado, cantidad_mediciones, primera_medicion, ultima_medicion | 0 / 10 | Incluye cero lecturas, MIN/MAX NULL para esos sensores |
| `vw_exportacion_hdfs` | id_observacion, sensor_id, zona_id, tipo_sensor, variable, valor, unidad, fecha_utc, fuente, sintetico, latitud, longitud | 0 / 100 | Mismo número de lecturas, sin deduplicar ni convertir a float |

Tipos y orden completos se verifican con aserciones en `verificar_sprint2.sql` y
están registrados en `post_migracion/contratos-vistas.log`. Se conserva el esquema
del resumen original al pasar de COUNT condicional a SUM CASE con ELSE 0.

`mv_indicadores_diarios`: claves `dia_utc DATE`, `zona_id VARCHAR(64)`,
`variable VARCHAR(120)`, `unidad VARCHAR(40)`, `fuente VARCHAR(180)`,
`sintetico BOOLEAN`; medidas `cantidad_mediciones BIGINT`,
`promedio/minimo/maximo NUMERIC`. Filas persistentes: **0 / 8**.
Índice único válido sobre las seis claves, sin expresiones ni predicado y con
`NULLS NOT DISTINCT`. Los duplicados naturales de lectura aumentan COUNT; no se
eliminan. Una fuente desconocida produce un solo grupo NULL por clave, comprobado
tras el refresco ordinario y el concurrente.

El primer CREATE la deja poblada, incluso con cero filas. Reinstalar no refresca.
La prueba crea siete grupos propios con tres variables y varias fuentes, comprueba
estadísticas esperadas y compara toda la MV con la agregación SQL directa.
Después de actualizar una lectura, la MV conserva el valor antiguo hasta el
refresco y el refresco concurrente refleja el cambio. El rollback restaura el
contenido anterior a la prueba. No se midió rendimiento a escala ni contención.
Requisitos del refresco: [documentación oficial PostgreSQL 16](https://www.postgresql.org/docs/16/sql-refreshmaterializedview.html).

La exportación es una **propuesta de integración**, sin acuerdo formal ni archivos
HDFS generados. BIGINT→texto exacto probado con `-9223372036854775807`; ceros del
sensor/zona preservados. `valor` mantiene NUMERIC(18,6), probado con
`999999999999.123456`; no convierte negativos ni inventa calificadores EPA.
TIMESTAMPTZ preserva el instante: configurar sesión UTC al serializar.
Fuentes exactas EPA→false, DEMO→true y otras→NULL; ninguna fuente desconocida se
convierte en real. Catálogo actual de ubicación, sin historial de traslados.
No se homologa LC/25 C por compartir unidad ni se iguala el ID con MongoDB.

## G. Triggers, auditoría y permisos

Se mantienen `fn_registrar_cambio_estado`, `trg_cambio_estado_sensor`,
`historial_estado_sensor`, `fn_actividad_sensores` y `sp_cambiar_estado_sensor`.
Se añaden las tres funciones y cuatro triggers del ZIP:

| Función / trigger | Evento | Resultado probado |
|---|---|---|
| `fn_validar_fecha_instalacion` / `trg_validar_fecha_instalacion` | sensor BEFORE INSERT / UPDATE OF fecha_instalacion | Hoy/pasado UTC y NULL aceptados; futuro INSERT y UPDATE rechazados 23514 |
| `fn_validar_medicion` / `trg_validar_medicion` | medicion BEFORE INSERT / UPDATE | Positivo, cero y negativo aceptados; NaN y fuente vacía/blanca rechazados 23514 |
| `fn_auditar_cambio` / `trg_auditar_sensor` | sensor AFTER INSERT / UPDATE / DELETE | NEW/OLD según evento, usuario efectivo, clock_timestamp; sin UPDATE idéntico |
| `fn_auditar_cambio` / `trg_auditar_medicion` | medicion AFTER UPDATE / DELETE | OLD/NEW correctos; INSERT no genera auditoría masiva; sin UPDATE idéntico |

Fuente/valor NULL siguen siendo 23502 por NOT NULL original. Infinity y -Infinity
son 22003 en NUMERIC(18,6), antes del trigger, porque este tipo limitado no puede
representarlos. Una tabla **temporal** con NUMERIC sin límite y el mismo trigger
verifica su rechazo 23514 para ambos infinitos; no se alteró `medicion`.
Referencia: [tipos numéricos de PostgreSQL 16](https://www.postgresql.org/docs/16/datatype-numeric.html).
Los triggers no validan retroactivamente todas las filas anteriores a la migración.

Auditoría: identidad BIGINT ALWAYS, tabla/operación/fecha/usuario obligatorios,
CHECK de operación e índice `(tabla,fecha_utc)` verificados; JSONB anterior/nuevo.
No es inmutable, no registra TRUNCATE ni lecturas, y revierte con la transacción.
Una llamada al procedimiento que cambia estado produce historial y auditoría;
repetir el mismo estado no genera entradas adicionales. La FK RESTRICT impide
borrar el sensor hasta retirar su historial propio de prueba.

Inspección real en `entorno/permisos-auditoria.log`: propietario javier,
ACL NULL en tabla/secuencia/funciones; las funciones son SECURITY INVOKER.
ACL NULL representa privilegios predeterminados, no ausencia universal de acceso:
el propietario tiene acceso y las funciones conservan EXECUTE predeterminado.
Solo existe javier como rol de login. Roles predefinidos no equivalen a una cuenta
de aplicación. **BLOCKED** la prueba con rol escritor real, sin inventar otro rol.

Propuesta, **no ejecutada**, para revisar con un rol ya aprobado (no crea roles):

```sql
GRANT USAGE ON SCHEMA public TO rol_escritor_aprobado;
GRANT INSERT ON public.auditoria_cambios TO rol_escritor_aprobado;
GRANT USAGE ON SEQUENCE public.auditoria_cambios_id_auditoria_seq TO rol_escritor_aprobado;
-- Mantener solo los permisos de negocio ya aprobados para sensor/medicion.
-- Revisar también INSERT/USAGE del historial existente para cambios de estado.
-- SELECT de auditoría solo a revisores autorizados; sin UPDATE/DELETE/TRUNCATE.
```

El modelo INVOKER requiere INSERT de auditoría al escritor, por lo que puede
permitirle insertar entradas directamente: no constituye evidencia antifraude.
Coordinar retención, acceso a OLD/NEW y endurecimiento con el equipo antes de Azure.

## H. Reproducción en Ubuntu sin cambios globales

Desde la raíz del repositorio, con los binarios PostgreSQL 16 ya instalados.
Este bloque crea un clúster y bases nuevos; no usa el servicio del sistema.
Los comandos SQL son los ejecutados durante esta validación; el registro JSONL
de E conserva sus rutas y argumentos exactos de esta sesión.

```bash
set -euo pipefail
for pg_s2_var in ${!PG@}; do unset "$pg_s2_var"; done
pg_s2_bin=/usr/lib/postgresql/16/bin
pg_s2_tmp=$(mktemp -d /tmp/smartcity-pg-s2.XXXXXX)
pg_s2_e=$(mktemp -d "$HOME/Documentos/SmartCity_Evidencias_Sprint2_Dylan_Postgres/repro_XXXXXX")
pg_s2_user=$(id -un)
mkdir -m 700 "$pg_s2_tmp/socket"
export PGOPTIONS='-c timezone=UTC'
"$pg_s2_bin/initdb" -D "$pg_s2_tmp/pgdata" -U "$pg_s2_user" \
  --encoding=UTF8 --locale=C.UTF-8 --auth-local=trust --auth-host=reject \
  > "$pg_s2_e/initdb.log"
"$pg_s2_bin/pg_ctl" -D "$pg_s2_tmp/pgdata" -l "$pg_s2_e/servidor.log" \
  -o "-k $pg_s2_tmp/socket -p 55432 -c listen_addresses='' -c unix_socket_permissions=0700" -w start
pg_s2_psql=("$pg_s2_bin/psql" -X -w -h "$pg_s2_tmp/socket" -p 55432 \
  -U "$pg_s2_user" -v ON_ERROR_STOP=1 -A -t)
for pg_s2_db in smartcity_dylan_s2_vacia smartcity_dylan_s2_muestra; do
  "$pg_s2_bin/createdb" -w -h "$pg_s2_tmp/socket" -p 55432 -U "$pg_s2_user" "$pg_s2_db"
  "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/01_schema.sql
  "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/verificar_esquema.sql
  "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/pruebas_integridad.sql
  if [[ $pg_s2_db == smartcity_dylan_s2_muestra ]]; then
    "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/02_seed.sql
    "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/03_indices.sql
    "${pg_s2_psql[@]}" -d "$pg_s2_db" -c 'REFRESH MATERIALIZED VIEW public.mv_resumen_mediciones_diarias'
  fi
  "$pg_s2_bin/pg_dump" -w -h "$pg_s2_tmp/socket" -p 55432 -U "$pg_s2_user" \
    -Fc -f "$pg_s2_e/$pg_s2_db-antes.dump" "$pg_s2_db"
  "$pg_s2_bin/pg_restore" -l "$pg_s2_e/$pg_s2_db-antes.dump" > "$pg_s2_e/$pg_s2_db-listado.txt"
  sha256sum "$pg_s2_e/$pg_s2_db-antes.dump"
  for pg_s2_etapa in antes despues; do
    for pg_s2_sql in postgres/consultas/Q*.sql postgres/complementarias/C*.sql; do
      if [[ $pg_s2_db == smartcity_dylan_s2_vacia && $pg_s2_sql == */C05.sql ]]; then
        "${pg_s2_psql[@]}" -d "$pg_s2_db" -c 'BEGIN; REFRESH MATERIALIZED VIEW public.mv_resumen_mediciones_diarias;' \
          -f "$pg_s2_sql" -c 'ROLLBACK;' > "$pg_s2_e/$pg_s2_db-$(basename "$pg_s2_sql")-$pg_s2_etapa.txt"
      else
        "${pg_s2_psql[@]}" -d "$pg_s2_db" -f "$pg_s2_sql" \
          > "$pg_s2_e/$pg_s2_db-$(basename "$pg_s2_sql")-$pg_s2_etapa.txt"
      fi
    done
    if [[ $pg_s2_etapa == antes ]]; then
      "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/instalar_sprint2.sql
      "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/verificar_sprint2.sql
      "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/pruebas_sprint2.sql
      "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/pruebas_sprint2_adicionales.sql
      if [[ $pg_s2_db == smartcity_dylan_s2_vacia ]]; then
        "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/pruebas_integridad.sql
      fi
      for pg_s2_n in 1 2; do
        "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/instalar_sprint2.sql
        "${pg_s2_psql[@]}" -d "$pg_s2_db" -f postgres/verificar_sprint2.sql
      done
    fi
  done
  for pg_s2_sql in postgres/consultas/Q*.sql postgres/complementarias/C*.sql; do
    diff -u "$pg_s2_e/$pg_s2_db-$(basename "$pg_s2_sql")-antes.txt" \
      "$pg_s2_e/$pg_s2_db-$(basename "$pg_s2_sql")-despues.txt"
  done
done
"$pg_s2_bin/createdb" -w -h "$pg_s2_tmp/socket" -p 55432 -U "$pg_s2_user" smartcity_dylan_s2_restaurada
"$pg_s2_bin/pg_restore" -w -h "$pg_s2_tmp/socket" -p 55432 -U "$pg_s2_user" \
  --exit-on-error -d smartcity_dylan_s2_restaurada "$pg_s2_e/smartcity_dylan_s2_muestra-antes.dump"
"${pg_s2_psql[@]}" -d smartcity_dylan_s2_restaurada -f postgres/verificar_esquema.sql
"$pg_s2_bin/pg_ctl" -D "$pg_s2_tmp/pgdata" -m fast -w stop
```

`set -e` conserva el fallo real y detiene la secuencia; si se interrumpe antes del
último comando, detener **solo ese clúster privado** con el mismo `pg_ctl -D`.
No borrar ni reutilizar bases previas para forzar resultados. Si faltan binarios,
reportar dependencia PostgreSQL 16 y coordinar instalación; no hay instalación
global automática. El bloque repite las suites corregidas; para reproducir el
fallo original usar únicamente la copia intacta del ZIP en una base descartable,
esperando salida 3. La evidencia de conservación detallada y el caso negativo de
contrato están en E; no se recrean por el simple NOTICE de estas suites.

## I. Respaldos, riesgos y dependencias

Ambos dumps previos son formato custom y permanecen fuera del repositorio:

| Archivo relativo a E/respaldos | Bytes | SHA-256 |
|---|---:|---|
| `smartcity_dylan_s2_vacia-antes.dump` | 27040 | `728b4b7b22e5ea7b73f2ab9e28a72eb6cce7b536088ee14e6c74a4f6927e8268` |
| `smartcity_dylan_s2_muestra-antes.dump` | 29123 | `a25ead4d461d5b3d98538458e08c5cd9497167e644a8ef1a6fc8a4e9cf1b4cb4` |

Los hashes también están en archivos `*-sha256.txt`. `pg_restore -l` pasó para ambos. El poblado se restauró
en una tercera base nueva; filas iguales, PK/FK iguales y CHECK equivalentes con
la diferencia de representación documentada en E. La restauración no modifica
la copia original ni la base migrada.

Los ROLLBACK no revierten secuencias. En la muestra, después de todas las pruebas,
`historial_estado_sensor_id_historial_seq` pasó de 1 a 5; la nueva auditoría quedó
en 57 y `medicion_id_medicion_seq` en 41, con **100 mediciones y cero auditorías**
persistentes. Valores detallados en snapshots antes/final. Son efectos esperados,
no pérdida de filas ni prueba de conteos por `max(id)`.

- Fabio: acordar nombres y uso de la MV, refresco tras ETL, CTE/ventanas y consumo
  visual; sus 15 consultas existentes se conservaron y regresaron sin diferencias.
- Edward: acuerdo de fuentes, clasificación sintética, clave de observación y
  deduplicación cruzada, decimales y serialización UTC. El contrato Spark no acepta
  automáticamente `sintetico=NULL`; requerirá clasificación explícita.
- Dylan: aceptar esta corrección de prueba, conservar trazabilidad, coordinar
  exportación y consumidores HDFS/Hive, nodos y formato; esta vista no los implementa.
- Equipo/operación: rol escritor real y permisos, acceso/retención de auditoría,
  copia EPA local autorizada, rendimiento/espacio e inventario previo a cualquier
  migración compartida. Ninguna tarea en Azure fue ejecutada.

El modelo conserva datos, pero una exportación no reconstruye calificadores EPA
perdidos en el modelo original ni deduplica observaciones entre motores. El
instalador no valida por sí solo definiciones preexistentes incompatibles. No hay
evidencia de rendimiento masivo, alta concurrencia, seguridad de rol de aplicación,
despliegue remoto o funcionamiento HDFS.

## J. Conclusión y entrega

Instalación y validación funcional local **PASS** en PostgreSQL 16.15 con base vacía
y muestra DEMO determinista. Fallo original corregido y documentado, sin fallos
funcionales pendientes en el alcance ejecutado. Dos pruebas de integración quedan
**BLOCKED** explícitamente: rol real de aplicación y copia EPA a escala real.

Contribuye a código fuente, documentación/atributos, preparación del componente
relacional y defensa técnica. No acredita por sí solo el criterio completo
PostgreSQL de CTE/ventanas ni comparación tecnológica, dashboard, Spark, HDFS o
interfaz; requiere las integraciones del equipo y evidencia de volumen del
enunciado. No se implementaron tareas de Fabio ni Hadoop.

Entrega local de diez archivos nuevos respecto a development: los siete del ZIP
(prueba y documentación ampliadas) más `postgres/verificar_sprint2.sql`,
`postgres/pruebas_sprint2_adicionales.sql` y este documento. Los 107 archivos
originales no cambian. Commit local autorizado tras validar, con identidad Git
existente de Javier; autoría de la implementación de Dylan reconocida arriba.
Mensaje: `feat(postgres): integrar y validar mejoras del sprint 2 de Dylan`.
SHA final en el informe de entrega y en el registro externo de Git para evitar
referencias circulares dentro del propio commit. Sin push, PR, merge, rebase ni Azure.
