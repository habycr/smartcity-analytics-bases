"""Prueba JDBC con el JRE y standalone que se entregan para DBeaver.

Gateway Java temporal, autenticado y local; no abre ni modifica el workspace
gráfico. Requiere requirements-spark.txt (Py4J), no instala Java global.
"""
import argparse
from decimal import Decimal
import json
import subprocess
from pathlib import Path

from py4j.java_gateway import JavaGateway,GatewayParameters,launch_gateway
from hadoop.ingesta import identificador,sha256


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--java',required=True);p.add_argument('--driver',required=True)
    p.add_argument('--snapshot-id',required=True);p.add_argument('--cantidad',type=int,required=True)
    p.add_argument('--salida',required=True);a=p.parse_args()
    base='smartcity_'+identificador(a.snapshot_id)
    with Path(a.salida+'.java.log').open('x') as log:
        port,token,proc=launch_gateway(port=0,classpath=str(Path(a.driver).resolve()),
            java_path=a.java,javaopts=['-Xmx256m','-Duser.timezone=UTC'],
            die_on_exit=True,enable_auth=True,return_proc=True,redirect_stdout=log,redirect_stderr=log)
        gateway=JavaGateway(gateway_parameters=GatewayParameters(port=port,auth_token=token,auto_convert=True))
        conn=None
        try:
            gateway.jvm.java.lang.Class.forName('org.apache.hive.jdbc.HiveDriver')
            conn=gateway.jvm.java.sql.DriverManager.getConnection('jdbc:hive2://127.0.0.1:10000/'+base+';auth=noSasl','hive','')
            stmt=conn.createStatement()
            rs=stmt.executeQuery('SELECT COUNT(*) FROM lecturas');rs.next();n=rs.getLong(1);rs.close()
            if n!=a.cantidad:raise ValueError('Conteo JDBC incorrecto')
            rs=stmt.executeQuery('SELECT MIN(valor),MAX(valor) FROM lecturas');rs.next()
            extremos=[str(rs.getBigDecimal(i)) for i in (1,2)];rs.close();stmt.close()
            reporte={'estado':'PASS','jdbc_url':'jdbc:hive2://127.0.0.1:10000/'+base+';auth=noSasl',
                'java':gateway.jvm.java.lang.System.getProperty('java.version'),
                'driver':conn.getMetaData().getDriverName(),'version_driver':conn.getMetaData().getDriverVersion(),
                'driver_sha256':sha256(a.driver),'cantidad':n,'minimo_maximo_decimal':extremos,
                'interfaz_grafica':'No automatizada; conexión con mismo JRE y driver standalone comprobada'}
        finally:
            if conn:conn.close()
            try:gateway.shutdown()
            finally:
                # Algunos hilos JDBC no daemon sobreviven al cierre del gateway.
                # Se detiene SOLO este hijo temporal, nunca HiveServer2/HDFS.
                if proc.poll() is None:proc.terminate()
                try:proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill();proc.wait(timeout=5)
    # Publicar PASS solo después de cerrar también el proceso temporal.
    with Path(a.salida).open('x') as f:json.dump(reporte,f,ensure_ascii=False,indent=2)
    print(json.dumps(reporte,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
