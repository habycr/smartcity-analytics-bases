"""Control aislado de Compose o diagnóstico nativo; nunca elimina volúmenes.

El modo nativo ejecuta dos DataNodes reales, pero NO acredita dos contenedores.
Todos los comandos efectivos y códigos se guardan en SMARTCITY_EVIDENCIA.
"""
import argparse
from contextlib import contextmanager
import hashlib
import getpass
import json
import os
import re
import signal
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
SERVICIOS = ('namenode', 'datanode1', 'datanode2', 'metastore', 'hiveserver2')


class Cluster:
    def __init__(self):
        self.backend = os.environ.get('SMARTCITY_BACKEND', 'compose')
        if self.backend not in ('compose', 'local'):
            raise ValueError('Backend permitido: compose o local')
        self.evidencia = Path(os.environ['SMARTCITY_EVIDENCIA']).resolve()
        if self.evidencia == RAIZ or RAIZ in self.evidencia.parents:
            raise ValueError('La evidencia debe quedar fuera del repositorio')
        self.evidencia.mkdir(parents=True, exist_ok=True)
        self.proyecto = os.environ.get('SMARTCITY_PROJECT', 'smartcity_hadoop_s2')
        if not re.fullmatch(r'smartcity_[a-z0-9_]+', self.proyecto):
            raise ValueError('Proyecto Docker debe comenzar smartcity_')
        if self.backend == 'local':
            self.runtime = Path(os.environ['SMARTCITY_HADOOP_RUNTIME']).resolve()
            self.estado = Path(os.environ['SMARTCITY_HADOOP_STATE']).resolve()
            if self.estado == RAIZ or RAIZ in self.estado.parents:
                raise ValueError('El estado debe quedar fuera del repositorio')
            self.estado.mkdir(parents=True, exist_ok=True)
            marca = self.estado/'SMARTCITY_HADOOP_STATE.json'
            identidad = {'proyecto': self.proyecto, 'runtime': str(self.runtime)}
            if marca.exists():
                if json.loads(marca.read_text()) != identidad:
                    raise ValueError('Estado pertenece a otra implementación')
            elif any(self.estado.iterdir()):
                raise ValueError('Estado existente no reconocido; no se modifica')
            else:
                marca.write_text(json.dumps(identidad))
        else:
            self._validar_docker()

    def _validar_docker(self):
        if not shutil.which('docker'):
            (self.evidencia/'docker-bloqueado.json').write_text(json.dumps({
                'estado':'BLOCKED','causa':'Docker Engine/Compose no instalados','backend_solicitado':'compose'}))
            raise RuntimeError('BLOCKED: falta Docker Engine/Compose; el backend nativo no acredita contenedores')
        contexto=json.loads(self.ejecutar(['docker','context','inspect']))[0]
        host=(os.environ.get('DOCKER_HOST') if not os.environ.get('DOCKER_CONTEXT') else None) or contexto['Endpoints']['docker']['Host']
        if not host.startswith('unix://'):
            raise ValueError('Solo se permite Docker local mediante socket Unix')
        self.ejecutar(['docker','compose','version','--short'])
        self.ejecutar(['docker','info','--format','{{.ServerVersion}}'])
        recursos=self.ejecutar(['docker','ps','-a','--filter','label=com.docker.compose.project='+self.proyecto,
            '--format','{{.Label "org.smartcity.component"}}|{{.Label "com.docker.compose.service"}}'])
        for linea in recursos.splitlines():
            componente,servicio=linea.split('|')
            if componente!='hadoop-sprint2' or servicio not in SERVICIOS:
                raise ValueError('Recursos ajenos con el mismo proyecto; no se modifican')
        volumenes=self.ejecutar(['docker','volume','ls','--filter','name='+self.proyecto+'_',
            '--format','{{.Name}}|{{.Label "org.smartcity.component"}}|{{.Label "com.docker.compose.project"}}'])
        for linea in volumenes.splitlines():
            nombre,componente,proyecto=linea.split('|')
            if nombre not in {self.proyecto+'_'+s for s in SERVICIOS} or componente!='hadoop-sprint2' or proyecto!=self.proyecto:
                raise ValueError('Volúmenes ajenos con el mismo nombre; no se modifican')

    def ejecutar(self, cmd, *, env=None, esperado=0, timeout=600):
        t = time.perf_counter()
        try:
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            def texto(v):return v.decode(errors='replace') if isinstance(v,bytes) else (v or '')
            registro={'backend':self.backend,'comando':list(map(str,cmd)),
                'exitcode':None,'estado':'TIMEOUT','esperado':esperado,'segundos':time.perf_counter()-t,
                'stdout':texto(exc.stdout),'stderr':texto(exc.stderr)}
            with (self.evidencia/'comandos.jsonl').open('a') as f:
                f.write(json.dumps(registro,ensure_ascii=False)+'\n')
            raise RuntimeError('Tiempo máximo excedido; consultar comandos.jsonl') from exc
        registro = {'backend': self.backend, 'comando': list(map(str, cmd)),
                    'exitcode': p.returncode, 'esperado': esperado,
                    'segundos': time.perf_counter()-t, 'stdout': p.stdout, 'stderr': p.stderr}
        with (self.evidencia/'comandos.jsonl').open('a') as f:
            f.write(json.dumps(registro, ensure_ascii=False)+'\n')
        if p.returncode != esperado:
            raise RuntimeError(f'Comando falló ({p.returncode}): {cmd[0]}\n{p.stderr[-2500:]}\n{p.stdout[-1500:]}')
        return p.stdout

    def compose(self, *args):
        return self.ejecutar(['docker', 'compose', '-p', self.proyecto,
                             '-f', str(RAIZ/'hadoop/compose.yaml'), *args], timeout=1800)

    def _configurar(self, servicio):
        raiz = self.estado/servicio
        conf = raiz/'conf'
        conf.mkdir(parents=True, exist_ok=True)
        for nombre in ('log4j.properties','hive-log4j2.properties'):
            shutil.copyfile(RAIZ/'hadoop/config'/nombre,conf/nombre)
        for nombre in ('core-site.xml', 'hdfs-site.xml', 'mapred-site.xml', 'hive-site.xml'):
            arbol = ET.parse(RAIZ/'hadoop/config'/nombre)
            for propiedad in arbol.getroot().findall('property'):
                nodo = propiedad.find('value')
                nodo.text = nodo.text.replace('hdfs://namenode:', 'hdfs://127.0.0.1:').replace(
                    'namenode:8020', '127.0.0.1:8020').replace('thrift://metastore:', 'thrift://127.0.0.1:')
                nodo.text = nodo.text.replace('/data/', str(raiz)+'/')
                if propiedad.findtext('name')=='hadoop.proxyuser.hive.hosts':
                    propiedad.find('name').text='hadoop.proxyuser.'+getpass.getuser()+'.hosts'
                    nodo.text='127.0.0.1'
                if propiedad.findtext('name') in ('hive.server2.thrift.bind.host','hive.server2.webui.host','hive.metastore.thrift.bind.host'):
                    nodo.text = '127.0.0.1'
                if propiedad.findtext('name') == 'dfs.namenode.http-address':
                    nodo.text = '127.0.0.1:9870'
                # Todos los clientes/metastore usan el MISMO catálogo Derby remoto.
                if propiedad.findtext('name') == 'javax.jdo.option.ConnectionURL':
                    nodo.text = 'jdbc:derby:;databaseName='+str(self.estado/'metastore/derby')+';create=true'
            if nombre == 'hdfs-site.xml' and servicio.startswith('datanode'):
                offset = 10000 if servicio == 'datanode1' else 20000
                for clave, valor in {
                    'dfs.datanode.address': '127.0.0.1:'+str(offset+9866),
                    'dfs.datanode.ipc.address': '127.0.0.1:'+str(offset+9867),
                    'dfs.datanode.http.address': '127.0.0.1:'+str(offset+9864),
                    'dfs.datanode.hostname': '127.0.0.1',
                }.items():
                    p = ET.SubElement(arbol.getroot(), 'property')
                    ET.SubElement(p, 'name').text = clave
                    ET.SubElement(p, 'value').text = valor
            arbol.write(conf/nombre, encoding='utf-8', xml_declaration=True)
        for carpeta in ('tmp', 'logs', 'pids', 'hive-scratch', 'operation-logs'):
            (raiz/carpeta).mkdir(exist_ok=True)
        return raiz, conf

    def entorno(self, servicio='namenode'):
        raiz, conf = self._configurar(servicio)
        env = dict(os.environ)
        # Hive interpreta cualquier DEBUG heredado como JDWP suspend=y.
        # No modificar el entorno del usuario; aislar únicamente nuestros hijos.
        for k in ('DEBUG','HIVE_MAIN_CLIENT_DEBUG_OPTS','HIVE_CHILD_CLIENT_DEBUG_OPTS'):
            env.pop(k,None)
        env.update(JAVA_HOME=str(self.runtime/'usr/local/openjdk-8'),
                   HADOOP_HOME=str(self.runtime/'opt/hadoop'), HIVE_HOME=str(self.runtime/'opt/hive'),
                   HADOOP_CONF_DIR=str(conf), HIVE_CONF_DIR=str(conf), HADOOP_LOG_DIR=str(raiz/'logs'),
                   HADOOP_PID_DIR=str(raiz/'pids'), HADOOP_IDENT_STRING=self.proyecto+'_'+servicio,
                   HADOOP_HEAPSIZE_MAX='640' if servicio == 'hiveserver2' else '256',
                   HADOOP_CLIENT_OPTS=('-Xmx640m' if servicio == 'hiveserver2' else '-Xmx256m')+' -Duser.timezone=UTC',
                   HADOOP_OPTS='-Duser.timezone=UTC -Djava.io.tmpdir='+str(raiz/'tmp'), TZ='UTC')
        env['PATH'] = ':'.join([env['JAVA_HOME']+'/bin',env['HADOOP_HOME']+'/bin',env['HIVE_HOME']+'/bin',env['PATH']])
        return env

    def _pid(self, servicio):
        fichero = self.estado/servicio/'pid.json'
        if not fichero.exists():
            return None
        r = json.loads(fichero.read_text())
        try:
            cmd = Path(f"/proc/{r['pid']}/cmdline").read_bytes()
        except FileNotFoundError:
            return None
        if not cmd and Path(f"/proc/{r['pid']}/stat").read_text().split()[2]=='Z':
            return None
        # Hadoop puede colocar el classpath en un argfile. Verificar ejecutable
        # y la propiedad JVM privada evita depender de que conf aparezca literal.
        ejecutable=str(self.runtime/'usr/local/openjdk-8/bin/java').encode()
        marca=('-Djava.io.tmpdir='+str(self.estado/servicio/'tmp')).encode()
        if cmd.split(b'\0')[0]!=ejecutable or marca not in cmd.split(b'\0'):
            raise RuntimeError('PID no coincide con nuestro servicio; no se detiene')
        return r['pid']

    def iniciar_servicio(self, servicio):
        if servicio not in SERVICIOS:
            raise ValueError('Servicio desconocido')
        if self.backend == 'compose':
            return self.compose('up', '-d', servicio)
        if self._pid(servicio):
            return
        env = self.entorno(servicio)
        raiz = self.estado/servicio
        hh, hv = env['HADOOP_HOME'], env['HIVE_HOME']
        if servicio == 'namenode':
            datos = raiz/'nn'
            datos.mkdir(exist_ok=True)
            if not (datos/'current/VERSION').exists():
                if any(datos.iterdir()):
                    raise ValueError('NameNode no vacío sin VERSION; no se reformatea')
                self.ejecutar([hh+'/bin/hdfs','namenode','-format','-nonInteractive','-clusterid','smartcity-sprint2'],env=env)
            cmd = [hh+'/bin/hdfs','namenode']
        elif servicio.startswith('datanode'):
            (raiz/'dn').mkdir(exist_ok=True)
            cmd = [hh+'/bin/hdfs','datanode']
        elif servicio == 'metastore':
            # La metastore solo se inicializa si NO existe el directorio Derby.
            self.ejecutar([hv+'/bin/schematool','-dbType','derby',
                           '-info' if (raiz/'derby').exists() else '-initSchema'],env=env)
            cmd = [hv+'/bin/hive','--service','metastore','-p','9083']
        else:
            cmd = [hv+'/bin/hive','--service','hiveserver2']
        log = (self.evidencia/(servicio+'.log')).open('a')
        p = subprocess.Popen(cmd,env=env,cwd=raiz,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        (raiz/'pid.json').write_text(json.dumps({'pid':p.pid,'comando':cmd}))

    def detener_servicio(self, servicio):
        if servicio not in SERVICIOS:
            raise ValueError('Servicio desconocido')
        if self.backend == 'compose':
            return self.compose('stop', servicio)
        pid = self._pid(servicio)
        if pid:
            os.kill(pid, signal.SIGTERM)
            for _ in range(80):
                if not Path(f'/proc/{pid}').exists() or Path(f'/proc/{pid}/stat').read_text().split()[2]=='Z':
                    return
                time.sleep(.25)
            # No se usa kill -9 para forzar ni se borra estado para recuperarlo.
            raise RuntimeError('El servicio no terminó aún; revisar log antes de continuar')

    def hdfs(self, *args, esperado=0):
        if self.backend == 'compose':
            return self.ejecutar(['docker','compose','-p',self.proyecto,'-f',str(RAIZ/'hadoop/compose.yaml'),
                'exec','-T','-e','HADOOP_HEAPSIZE_MAX=128',
                '-e','HADOOP_CLIENT_OPTS=-Xmx128m -Duser.timezone=UTC',
                'namenode','hdfs',*args], esperado=esperado)
        env = self.entorno()
        return self.ejecutar([env['HADOOP_HOME']+'/bin/hdfs',*args],env=env,esperado=esperado)

    def hive(self, sql):
        args = ['beeline','-u','jdbc:hive2://127.0.0.1:10000/default;auth=noSasl','-n','hive',
                '--silent=true','--showHeader=false','--outputformat=tsv2',
                '-e','SET hive.variable.substitute=true;\n'+sql]
        if self.backend == 'compose':
            return self.ejecutar(['docker','compose','-p',self.proyecto,'-f',str(RAIZ/'hadoop/compose.yaml'),
                                  'exec','-T','-e','HADOOP_HEAPSIZE_MAX=256',
                                  '-e','HADOOP_CLIENT_OPTS=-Xmx256m -Duser.timezone=UTC',
                                  'hiveserver2',*args],timeout=1800)
        env = self.entorno('hiveserver2')
        args[0] = env['HIVE_HOME']+'/bin/beeline'
        # El cliente no necesita el heap del servidor.
        env['HADOOP_CLIENT_OPTS']='-Xmx256m -Duser.timezone=UTC'
        env['HADOOP_HEAPSIZE_MAX']='256'
        return self.ejecutar(args,env=env,timeout=1800)

    @contextmanager
    def _temporal_docker(self, carpeta):
        """Reserva un nombre propio; nunca limpia temporales de otra operación."""
        if carpeta not in ('transfer', 'descarga'):
            raise ValueError('Carpeta temporal desconocida')
        remoto = '/data/' + carpeta + '/' + uuid.uuid4().hex
        self.compose('exec', '-T', 'namenode', 'mkdir', '-p', '/data/' + carpeta)
        error = None
        try:
            yield remoto
        except BaseException as exc:
            error = exc
            raise
        finally:
            try:
                self.compose('exec', '-T', 'namenode', 'rm', '-f', '--', remoto)
            except Exception as limpieza:
                if error is None:
                    raise
                error.add_note('También falló la limpieza de ' + remoto + ': ' + str(limpieza))

    @staticmethod
    def _sha256(ruta):
        with Path(ruta).open('rb') as archivo:
            return hashlib.file_digest(archivo, 'sha256').hexdigest()

    def _sha256_docker(self, remoto):
        texto = self.compose('exec', '-T', 'namenode', 'sha256sum', '--', remoto)
        resumen = texto.split()[0] if texto.split() else ''
        if not re.fullmatch('[0-9a-f]{64}', resumen):
            raise ValueError('SHA-256 Docker inválido')
        return resumen

    def subir(self, origen, destino):
        """Sin -f: nunca sobrescribe HDFS. Verifica la copia Docker y la limpia."""
        origen = Path(origen).resolve(strict=True)
        if not origen.is_file():
            raise ValueError('La carga requiere un archivo regular')
        if self.backend == 'local':
            return self.hdfs('dfs', '-put', str(origen), destino)
        esperado = self._sha256(origen)
        with self._temporal_docker('transfer') as remoto:
            self.compose('cp', str(origen), 'namenode:' + remoto)
            if self._sha256_docker(remoto) != esperado:
                raise ValueError('SHA-256 de la copia Docker difiere del origen')
            return self.hdfs('dfs', '-put', remoto, destino)

    def descargar(self, origen, destino):
        """Descarga íntegra a archivo nuevo; falla sin publicar copias parciales."""
        destino = Path(destino)
        if destino.exists() or destino.is_symlink():
            raise ValueError('Descarga requiere archivo nuevo')
        if self.backend == 'local':
            return self.hdfs('dfs', '-get', origen, str(destino))
        # No crear un árbol temporal por intentar descargar un directorio.
        self.hdfs('dfs', '-test', '-f', origen)
        with self._temporal_docker('descarga') as remoto:
            self.hdfs('dfs', '-get', origen, remoto)
            esperado = self._sha256_docker(remoto)
            with tempfile.TemporaryDirectory(prefix='.smartcity-descarga-', dir=destino.parent) as carpeta:
                temporal = Path(carpeta) / 'datos'
                resultado = self.compose('cp', 'namenode:' + remoto, str(temporal))
                if self._sha256(temporal) != esperado:
                    raise ValueError('SHA-256 de la descarga Docker difiere del origen')
                # Publicación exclusiva: link falla si otro proceso creó el destino.
                os.link(temporal, destino)
                return resultado

    def esperar(self, tipo, segundos=180):
        fin = time.monotonic()+segundos
        ultimo = ''
        while time.monotonic()<fin:
            try:
                if tipo == 'hdfs':
                    texto = self.hdfs('dfsadmin','-report')
                    if 'Live datanodes (2)' in texto and 'OFF' in self.hdfs('dfsadmin','-safemode','get'):
                        return texto
                elif tipo == 'metastore':
                    if self.backend=='compose':
                        self.compose('exec','-T','hiveserver2','bash','-c','exec 3<>/dev/tcp/metastore/9083')
                        return 'metastore accesible desde HiveServer2 por red Docker'
                    with socket.create_connection(('127.0.0.1',9083),timeout=2):
                        return 'metastore socket listo'
                else:
                    return self.hive('SHOW DATABASES;')
            except (RuntimeError, OSError) as exc:
                ultimo = str(exc)[-500:]
            time.sleep(3)
        raise RuntimeError('Servicio no disponible: '+tipo+' '+ultimo)

    def preparar_hdfs(self):
        rutas = ['/smartcity/'+p for p in ('raw/sensores','raw/mediciones','raw/eventos','raw/fuentes',
            'curated/sensores','curated/mediciones','curated/eventos','analytics/hadoop',
            'analytics/hive','analytics/spark','metadata','pruebas')]
        return self.hdfs('dfs','-mkdir','-p',*rutas)

    def iniciar(self, construir=False):
        if self.backend == 'compose':
            # Los cinco servicios comparten exactamente una imagen. Construirla
            # una vez evita cinco objetivos Bake simultáneos del mismo tag.
            if construir:
                self.ejecutar(['docker','build','--progress=plain','-t','smartcity-hadoop-hive:4.0.1-s2',
                    '-f',str(RAIZ/'hadoop/docker/Dockerfile'),str(RAIZ/'hadoop')],timeout=1800)
            self.compose('up','-d','--no-build')
        else:
            for s in SERVICIOS[:3]:
                self.iniciar_servicio(s)
            self.esperar('hdfs')
            self.preparar_hdfs()
            self.iniciar_servicio('metastore')
            self.esperar('metastore')
            self.iniciar_servicio('hiveserver2')
        self.esperar('hdfs')
        self.preparar_hdfs()
        self.esperar('hive')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('accion',choices=['iniciar','detener','verificar','preparar','hdfs','hive'])
    p.add_argument('args',nargs=argparse.REMAINDER)
    a = p.parse_args()
    c = Cluster()
    if a.accion == 'iniciar':
        if a.args not in ([],['--construir']):p.error('iniciar solo admite --construir')
        c.iniciar(construir=bool(a.args))
    elif a.accion == 'detener':
        for servicio in reversed(SERVICIOS): c.detener_servicio(servicio)
    elif a.accion == 'preparar': print(c.preparar_hdfs())
    elif a.accion == 'verificar':
        print(c.esperar('hdfs')); print(c.esperar('hive'))
    elif a.accion == 'hdfs': print(c.hdfs(*a.args))
    else: print(c.hive(' '.join(a.args)))


if __name__ == '__main__': main()
