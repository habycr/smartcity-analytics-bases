#!/usr/bin/env bash
set -euo pipefail
export TZ=UTC
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-/opt/smartcity/conf}
export HIVE_CONF_DIR=$HADOOP_CONF_DIR
export HADOOP_LOG_DIR=${HADOOP_LOG_DIR:-/data/logs}
export HADOOP_HEAPSIZE_MAX=${HADOOP_HEAPSIZE_MAX:-256}
mkdir -p "$HADOOP_LOG_DIR"
case ${1:?Indique namenode, datanode, metastore o hiveserver2} in
  namenode)
    if [[ ! -f /data/nn/current/VERSION ]]; then
      if [[ -n $(find /data/nn -mindepth 1 -print -quit) ]]; then
        echo 'NameNode no vacío sin VERSION: restaurar respaldo, no reformatear' >&2
        exit 2
      fi
      hdfs namenode -format -nonInteractive -clusterid smartcity-sprint2
    fi
    exec hdfs namenode ;;
  datanode) exec hdfs datanode ;;
  metastore)
    if [[ ! -d /data/metastore/derby ]]; then
      schematool -dbType derby -initSchema --verbose
    else
      schematool -dbType derby -info
    fi
    exec hive --service metastore -p 9083 ;;
  hiveserver2)
    # Hive guarda el PID de su wrapper. Al reiniciar el contenedor ese número
    # puede identificar al NUEVO wrapper: un directorio transitorio por arranque
    # evita confundirlo con el servidor anterior. No se elimina el PID previo.
    export HIVESERVER2_PID_DIR
    HIVESERVER2_PID_DIR=$(mktemp -d /data/tmp/hiveserver2-pid.XXXXXX)
    exec hive --service hiveserver2 ;;
  *) echo 'Servicio desconocido' >&2; exit 2 ;;
esac
