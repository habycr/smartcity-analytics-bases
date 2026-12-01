# Oficial Apache, linux/amd64; Hadoop 3.3.6, Hive 4.0.1, OpenJDK 8u342.
FROM apache/hive:4.0.1@sha256:848e58e8bd760a6f58f218621758ee59ce5de234286c90a10bc9a736c8c8aacc
USER root
RUN mkdir -p /data/nn /data/dn /data/metastore /data/logs /data/tmp \
    && chown -R hive:hive /data
COPY --chown=hive:hive config/ /opt/smartcity/conf/
COPY --chown=hive:hive docker/servicio.sh /opt/smartcity/servicio.sh
RUN chmod 0755 /opt/smartcity/servicio.sh
USER hive
ENV HADOOP_CONF_DIR=/opt/smartcity/conf HIVE_CONF_DIR=/opt/smartcity/conf TZ=UTC
WORKDIR /data
ENTRYPOINT ["/opt/smartcity/servicio.sh"]
