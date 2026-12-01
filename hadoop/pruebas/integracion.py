"""Pruebas HDFS/Hive reales, con evidencia. Servicio ausente nunca produce PASS.

Solo detiene/reinicia nuestros cinco servicios. El único rm HDFS elimina el
archivo de esta ejecución bajo /smartcity/pruebas/hdfs_operaciones/<UUID>.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import time
import uuid

from hadoop.cluster import Cluster,SERVICIOS
from hadoop.hive import parametros,sql_archivo,filas_tsv
from hadoop.ingesta import sha256,identificador
from hadoop.referencia import referencia,comparar


def comprobar(condicion,mensaje):
    if not condicion:raise ValueError(mensaje)


def replicacion(fsck):
    comprobar(bool(re.search(r'^Status:\s*HEALTHY\s*$',fsck,re.M)),'FSCK no está HEALTHY')
    bloques=[l for l in fsck.splitlines() if 'Live_repl=' in l]
    comprobar(bool(bloques),'FSCK no reporta bloques')
    for linea in bloques:
        nodos=set(re.findall(r'DatanodeInfoWithStorage\[([^,\]]+)',linea))
        comprobar(bool(re.search(r'\bLive_repl=2\b',linea)) and len(nodos)==2,
                  'Bloque sin dos réplicas en nodos distintos: '+linea)
    return len(bloques)


def probar(c,snapshot,persistencia=True,disponibilidad=True):
    raiz=Path(snapshot).resolve();m=json.loads((raiz/'manifiesto.json').read_text())
    sid=identificador(m['snapshot_id']);idrun=uuid.uuid4().hex
    salida=c.evidencia/'pruebas'/idrun;salida.mkdir(parents=True)
    resultados=[]
    def caso(nombre,fn):
        t=time.perf_counter()
        try:
            detalle=fn();estado='PASS'
        except Exception as exc:
            resultados.append({'caso':nombre,'estado':'FAIL','error':str(exc),'segundos':time.perf_counter()-t})
            guardar();raise
        resultados.append({'caso':nombre,'estado':estado,'detalle':detalle,'segundos':time.perf_counter()-t});guardar()
        print(estado,nombre,flush=True)
        return detalle
    def guardar():
        (salida/'resultados.json').write_text(json.dumps({'backend':c.backend,'snapshot_id':sid,'casos':resultados},indent=2,ensure_ascii=False))
    def estado():
        reporte=c.esperar('hdfs');(salida/'dfsadmin-report.txt').write_text(reporte)
        for campo in ('Missing blocks','Blocks with corrupt replicas'):
            comprobar(bool(re.search(r'^\s*'+campo+r':\s*0\s*$',reporte,re.M)),campo+' distinto de cero')
        return 'dos DataNodes registrados, cero bloques perdidos'
    caso('cluster_hdfs',estado)
    fsck=caso('replicacion_snapshot',lambda:c.hdfs('fsck','/smartcity/raw/mediciones/'+sid,'-files','-blocks','-locations'))
    (salida/'fsck-raw.txt').write_text(fsck)
    caso('dos_replicas_por_bloque',lambda:replicacion(fsck))
    def identidades():
        valores=[]
        for s in ('datanode1','datanode2'):
            if c.backend=='local':texto=(c.estado/s/'dn/current/VERSION').read_text()
            else:texto=c.compose('exec','-T',s,'cat','/data/dn/current/VERSION')
            (salida/(s+'-VERSION.txt')).write_text(texto)
            valores.append(re.search(r'^datanodeUuid=(.+)$',texto,re.M).group(1))
        comprobar(len(set(valores))==2,'DataNodes comparten UUID')
        return valores
    caso('uuid_distintos',identidades)
    propio='/smartcity/pruebas/hdfs_operaciones/'+idrun
    original=salida/'original.txt';original.write_text('SmartCity 00001 -0.125000 UTC µg/m³\n',encoding='utf-8')
    caso('mkdir',lambda:c.hdfs('dfs','-mkdir','-p',propio))
    caso('put',lambda:c.subir(original,propio+'/original.txt'))
    caso('ls',lambda:c.hdfs('dfs','-ls',propio))
    caso('cat',lambda:comprobar(c.hdfs('dfs','-cat',propio+'/original.txt')==original.read_text(),'Contenido CAT distinto'))
    recuperado=salida/'recuperado.txt'
    caso('get',lambda:c.descargar(propio+'/original.txt',recuperado))
    caso('sha256_get',lambda:comprobar(sha256(original)==sha256(recuperado),'SHA-256 distinto'))
    caso('ruta_inexistente',lambda:c.hdfs('dfs','-test','-e',propio+'/no_existe',esperado=1))
    if disponibilidad:
        def caida():
            c.hdfs('dfs','-setrep','-w','2',propio+'/original.txt')
            antes=c.hdfs('fsck',propio,'-files','-blocks','-locations');replicacion(antes)
            (salida/'fsck-antes-caida.txt').write_text(antes)
            try:
                c.detener_servicio('datanode2')
                fin=time.monotonic()+90
                while time.monotonic()<fin:
                    r=c.hdfs('dfsadmin','-report')
                    if 'Live datanodes (1)' in r:break
                    time.sleep(3)
                else:raise ValueError('No se confirmó un único DataNode vivo')
                (salida/'reporte-un-nodo.txt').write_text(r)
                comprobar(c.hdfs('dfs','-cat',propio+'/original.txt')==original.read_text(),'Archivo no legible tras caída real')
            finally:
                c.iniciar_servicio('datanode2');c.esperar('hdfs')
            c.hdfs('dfs','-setrep','-w','2',propio+'/original.txt')
            despues=c.hdfs('fsck',propio,'-files','-blocks','-locations');replicacion(despues)
            (salida/'fsck-recuperado.txt').write_text(despues)
            return 'lectura íntegra con un nodo; dos réplicas restauradas'
        caso('caida_real_y_recuperacion',caida)
    else:resultados.append({'caso':'caida_real_y_recuperacion','estado':'SKIP','motivo':'Omitido explícitamente por ejecutor'})
    caso('rm_archivo_propio',lambda:c.hdfs('dfs','-rm',propio+'/original.txt'))
    caso('rm_verificacion',lambda:c.hdfs('dfs','-test','-e',propio+'/original.txt',esperado=1))
    caso('hiveserver2_jdbc',lambda:c.hive('SHOW DATABASES;'))
    base='smartcity_'+sid
    def tablas_hive():
        tablas=c.hive('SHOW TABLES IN '+base+';')
        comprobar({'lecturas','eventos'}<=set(tablas.split()),'Faltan tablas Hive')
        return tablas
    caso('tablas_hive',tablas_hive)
    for tabla,tipo,nombre in [('lecturas','lecturas','mediciones'),('eventos','eventos','eventos')]:
        def ubicacion(tabla=tabla,nombre=nombre):
            texto=c.hive('DESCRIBE FORMATTED '+base+'.'+tabla+';')
            (salida/(tabla+'-describe.txt')).write_text(texto)
            comprobar('hdfs://' in texto and '/smartcity/curated/'+nombre+'/'+sid in texto,'Tabla no apunta al HDFS esperado')
            return 'ubicación HDFS confirmada'
        caso('ubicacion_'+tabla,ubicacion)
        caso('conteo_'+tabla,lambda tabla=tabla,tipo=tipo:comprobar(
            c.hive('SELECT count(*) FROM '+base+'.'+tabla+';').strip()==str(m[tipo]['validos']),'Conteo Hive distinto de manifiesto'))
    for consulta in ('H01','H02','H03','H04','H05'):
        def consulta_comparada(consulta=consulta):
            params=parametros(sid);sql=sql_archivo(consulta,params)
            texto=c.hive(sql);(salida/(consulta+'.tsv')).write_text(texto)
            esperado=referencia(raiz,consulta,params);comparar(filas_tsv(texto),esperado,consulta)
            (salida/(consulta+'-esperado.json')).write_text(json.dumps(esperado,ensure_ascii=False,indent=2))
            return {'filas':len(esperado),'referencia':'Arrow por lotes y Counter/Decimal independiente'}
        caso(consulta,consulta_comparada)
    for etiqueta,kwargs in [('intervalo',{'desde':'2025-01-01T00:00:00Z','hasta':'2025-01-02T00:00:00Z'}),
                            ('vacio',{'desde':'1800-01-01T00:00:00Z','hasta':'1800-01-02T00:00:00Z'}),
                            ('zona',{'zona_id':'DEMO-Z1'}),('observados',{'sintetico':False}),
                            ('sinteticos',{'sintetico':True})]:
        def filtrada(kwargs=kwargs):
            params=parametros(sid,**kwargs)
            obtenido=filas_tsv(c.hive(sql_archivo('H05',params)))
            comparar(obtenido,referencia(raiz,'H05',params),'H05')
            return len(obtenido)
        caso('H05_'+etiqueta,filtrada)
    if persistencia:
        def reiniciar():
            cuenta=c.hive('SELECT count(*) FROM '+base+'.lecturas;').strip()
            for s in reversed(SERVICIOS):c.detener_servicio(s)
            c.iniciar()
            comprobar(c.hive('SELECT count(*) FROM '+base+'.lecturas;').strip()==cuenta,'Datos/metastore no persistieron')
            comprobar('eventos' in c.hive('SHOW TABLES IN '+base+';'),'Catálogo no persistió')
            return 'reinicio real de los cinco servicios, HDFS y metastore conservados'
        caso('persistencia_reinicio',reiniciar)
    else:resultados.append({'caso':'persistencia_reinicio','estado':'SKIP','motivo':'Omitido explícitamente por ejecutor'})
    guardar();return salida


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--snapshot',required=True)
    p.add_argument('--sin-reinicio',action='store_true');p.add_argument('--sin-caida',action='store_true')
    a=p.parse_args();print(probar(Cluster(),a.snapshot,not a.sin_reinicio,not a.sin_caida))
