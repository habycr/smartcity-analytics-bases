# Evidencia local del ETL — 1 de diciembre de 2026

Registro transcrito de la ejecución comunicada por Edward (Windows, Java 17, PySpark 4.0.1, local[8], driver 12 GB). No es una prueba HDFS ni de otros servicios.

| Colección | Entrada | Aceptados | Rechazados | Duplicados |
|---|---:|---:|---:|---:|
| lecturas | 2071989 | 2071956 | 14 | 19 |
| eventos | 62 | 62 | 0 | 0 |
| alertas | 42 | 42 | 0 | 0 |
| incidentes | 23 | 23 | 0 | 0 |

Lecturas aceptadas: EPA 2.000.000 (PM2.5 1.000.000 y PM10 1.000.000); NOAA 43.156 (temperatura 21.582, humedad 21.574); simulación 28.800. Rechazos NOAA: 14 versiones con ID en conflicto; duplicados: 19. Los dos manifiestos RAW fueron verificados por SHA-256 local. No hubo condiciones originales mixtas ni referencias de eventos fuera de la instantánea. Volumen total RAW: 2.434.514.175 bytes; Parquet curated lecturas: 106.324.494 bytes. Duración ETL completo: 356,967 s. Se superaron los mínimos de Mongo y Spark y el umbral de 100 MB. ZIP originales EPA disponibles 101.518.524 bytes comprimidos; CSV NOAA 13.191.597 bytes. Medir descomprimidos con etl.medir_fuentes. Los ZIP de sitios y monitores no aparecieron en el equipo; los catálogos CSV existentes sí. No se acredita el volumen PostgreSQL actual hasta consultar su servidor.

El dataset EPA es 2025; NOAA incluye 2024 y 2025 y simulación enero de ambos años. La comparación debe usar celdas homólogas. No se inventan coordenadas para SIM; no se confunden eventos sintéticos con sucesos observados. Los resultados del ETL y manifiestos deben conservarse como archivos de evidencia, no subir el RAW a Git.

Pendientes de esta fase: publicaciones S01–S10, consultas Mongo, HDFS directo y Hive sobre el snapshot definitivo, integración PG, interfaz conectada y comparación de rendimiento final. No atribuir pruebas previas de los compañeros a esta ejecución local.
