# PostgreSQL — Sprint 2 | Mejoras del modelo

**Procedencia:** paquete de Dylan Guerrero González; integración y pruebas locales de
Javier Hernández el 2026-11-30. El texto del paquete se conserva a continuación;
los resultados reales y los comandos del clúster privado están en
[validacion_sprint2.md](validacion_sprint2.md). Sus resultados sustituyen el estado
«pendiente de ejecución» del paquete. No hubo despliegue ni publicación.

Migración incremental para PostgreSQL 16 basada en el DDL del Sprint 1. No reemplaza tablas originales ni recarga datos. Las consultas Q01–Q10 y su función temporal permanecen intactas; son responsabilidad de Fabio. Se conserva la vista materializada propuesta para coordinar su uso con Fabio (F3). No se incluye particionamiento ni benchmark SQL.

## Prueba local (Ubuntu)

Desde la raíz del repositorio, revisar `git status` y crear una rama si corresponde. Extraer el ZIP en la raíz; si ya se extrajo el paquete anterior, revisar sus cambios y retirar únicamente los archivos de ese paquete que quedan fuera de alcance. No borrar trabajo propio o ajeno.

```bash
sudo -u postgres psql -h /var/run/postgresql -d smartcity_pruebas -c 'SELECT current_database(), inet_server_addr(), version();'
sudo -u postgres pg_dump -h /var/run/postgresql -Fc smartcity_pruebas > ~/respaldo_antes_sprint2.dump
sudo -u postgres psql -h /var/run/postgresql -d smartcity_pruebas -v ON_ERROR_STOP=1 -f postgres/instalar_sprint2.sql
sudo -u postgres psql -h /var/run/postgresql -d smartcity_pruebas -v ON_ERROR_STOP=1 -f postgres/pruebas_sprint2.sql
```

El socket local evita una conexión accidental a Azure. Ajustar la ruta del socket o el nombre de la base si difieren. El instalador usa psql, no pgAdmin Query Tool. Cada archivo tiene su propia transacción; si uno falla, los anteriores pueden quedar instalados. Repetir las mismas definiciones es posible, pero no reconstruye una vista materializada existente. No publicar credenciales ni respaldos.

## Objetos y decisiones

- Cinco vistas permanentes: catálogo, detalle, resumen por ubicación, actividad (incluye sensores sin lecturas) y exportación HDFS. La ubicación corresponde al catálogo actual, no a un histórico de traslados. La vista permanente de resumen no sustituye ni modifica Q09, que conserva su vista temporal.
- Exportación: `id_observacion` es el ID relacional en texto, no el `_id` MongoDB. Acordar clave natural y fuente para deduplicación cruzada. `sintetico` se deriva únicamente de las fuentes EPA y DEMO conocidas; otras devuelven NULL y requieren clasificación explícita antes de exportar. No altera la tabla medicion. Exportar desde una sesión UTC.
- Vista materializada: día UTC, zona, variable, unidad, fuente y marca sintética. Conserva negativos EPA y separa variables y unidades. Coordinar con Fabio antes de integrar. Refrescar tras la carga con `REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv_indicadores_diarios;`. No hay refresco automático por fila; puede quedar desactualizada.
- Triggers: fecha de instalación no futura respecto al día UTC (NULL permitido); rechazo de NaN y fuentes vacías; los negativos se conservan. Las restricciones PK/FK/CHECK existentes no se duplican ni se cambia automáticamente el estado del sensor.
- Auditoría: registra INSERT/UPDATE/DELETE de sensores y UPDATE/DELETE de mediciones; omite actualizaciones sin cambio. JSONB OLD/NEW, usuario efectivo y fecha. No es inmutable ni captura TRUNCATE. Se revierte con la transacción. Los roles de escritura requieren permisos adecuados para insertar en auditoría y usar su secuencia; revisar permisos y retención antes de Azure.
- Pruebas: usan registros propios dentro de una transacción con ROLLBACK; las secuencias pueden avanzar. El refresco de prueba puede tomar tiempo y bloquear accesos. Ejecutar solo en copia local. Resultado esperado: NOTICE OK. Dylan no las ejecutó en PostgreSQL al preparar el paquete; Javier sí las ejecutó durante esta integración, con la corrección indicada abajo.

## Antes de Azure

Confirmar resultados locales, revisar permisos, diferencias de esquema y contrato de exportación; coordinar la materializada con Fabio. Respaldar y registrar evidencias reales. No desplegar hasta validar localmente y acordar los cambios con el equipo.

## Integración comprobada el 2026-11-30

- ZIP SHA-256: `75690e8cb2896579b4484d8b4396eea325de52c00c9a6c6fd3ca4ddd53587595`.
  Sus siete entradas se inspeccionaron antes de copiarlas. Los cinco scripts de
  implementación/instalación permanecen idénticos a los de Dylan.
- Base Git: `origin/development`, `eb32558fa912ef16e53a2b419e096d34aedd883d`.
  Rama nueva: `feature/sprint2-postgres-mejoras`. La rama Spark se conservó.
- PostgreSQL **16.15** real, clúster privado del usuario, socket Unix exclusivo,
  TCP deshabilitado. Sin modificaciones del servicio del sistema ni de Azure.
- Modelo físico real: **9 tablas/9 PK/7 FK** antes, **10/10/7** después.
  El traspaso dice ocho tablas: omite `historial_estado_sensor`. Se conserva
  esa tabla, su FK RESTRICT, su trigger y el procedimiento de cambio de estado.
- Fallo original reproducido: `pruebas_sprint2.sql` intentaba eliminar un sensor
  referenciado por su historial (`23503`, `fk_historial_sensor`, psql salida 3).
  Se corrigió solo la prueba: comprueba el historial y el rechazo del borrado,
  limpia exclusivamente ese historial de prueba y conserva el ROLLBACK final.
- Pasan la prueba corregida, el verificador extendido y **46 casos adicionales
  por base**, tanto sin datos como con 100 mediciones DEMO. Pasan dos
  reinstalaciones en cada base y las 15 consultas históricas producen exactamente
  las mismas salidas antes/después. Las 32 pruebas históricas se ejecutaron antes
  de cargar datos en ambas bases y también después de migrar la base vacía.
- `verificar_sprint2.sql`: verificador de solo lectura del contrato extendido;
  `pruebas_sprint2_adicionales.sql`: pruebas transaccionales de bordes, cardinalidad,
  precisión, UTC, refrescos, validadores, auditoría e historial. Son apoyo de Javier,
  no archivos recibidos del ZIP.
- Los datos y restricciones originales conservan sus huellas. Auditoría final:
  cero filas de prueba. Las secuencias sí avanzaron. Ambos respaldos previos se
  verificaron con `pg_restore -l`; el poblado se restauró realmente en una tercera
  base y conserva todas sus filas y PK/FK.
- Quedan **BLOCKED** la prueba con un rol real de aplicación (no hay uno
  autorizado disponible) y la validación sobre copia de datos EPA a escala real.
  Los PASS como propietario/superusuario no validan permisos de aplicación.
  La muestra DEMO no acredita volumen, rendimiento distribuido ni integración.

## Contrato de intercambio propuesto

La vista ofrece los doce campos enumerados arriba, una fila por `medicion`, sin
deduplicación ni conversión a coma flotante. `id_observacion` es la representación
decimal textual exacta de `medicion.id_medicion` BIGINT; admite el ID negativo EPA
y no reemplaza ni garantiza igualdad con `_id` de MongoDB. `sensor_id`/`zona_id`
conservan sus cadenas y ceros iniciales. `valor` conserva NUMERIC(18,6); sus
promedios son NUMERIC. El tipo base puede redondear entradas de más de seis
decimales: la vista no recupera precisión anterior ni corrige ese comportamiento.

`fecha_utc` conserva el instante TIMESTAMPTZ; la salida textual depende de la sesión,
por lo que se debe exportar con `SET TIME ZONE 'UTC'` y un formato UTC explícito.
Las coordenadas son NUMERIC(9,6) del catálogo actual. No se reconstruyen calificadores
EPA ni historial de ubicación. `pm25` y `pm10` permanecen separados; compartir
`µg/m³` no homologa condiciones LC/25 C. Fuentes desconocidas conservan
`sintetico=NULL`: clasificar con Edward antes de consumir en un contrato que exija
booleano no nulo. La propuesta necesita acuerdo de Edward, Dylan y Fabio.

El índice `NULLS NOT DISTINCT` y el refresco concurrente se comprobaron con grupos
de fuente desconocida. La MV se crea poblada y no se actualiza por fila ni por
reinstalación. La instalación es incremental por archivo, no atómica en conjunto;
`IF NOT EXISTS` no comprueba definiciones preexistentes. El verificador revisa
estructura e índice; la prueba contrasta valores con SQL directo. Ninguno constituye
una comparación exhaustiva de toda definición SQL posible.

No se exportó a HDFS. No se implementaron consultas, dashboard, benchmark,
particionamiento, Hadoop ni Hive. Coordinar el uso y refresco de la MV con Fabio,
el formato/clave y fuentes con Edward y el consumidor distribuido con Dylan.
