"""Pruebas unitarias reales del contrato; no requieren HDFS ni bases activas."""
import copy
from datetime import datetime,timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import pyarrow.parquet as pq
import pyarrow as pa
import yaml

from hadoop.ingesta import normalizar,crear_snapshot,leer_jsonl,sha256,identificador
from hadoop.hive import parametros
from hadoop.exportar_postgres import mapear,COLUMNAS
from hadoop.referencia import referencia
from hadoop.cluster import Cluster
from hadoop.carga import validar_parquet,cargar
from hadoop.ingesta import LECTURAS
from hadoop.ingesta import filas_mongo
from hadoop.pruebas.integracion import replicacion
from hadoop.hive import main as hive_main
from contextlib import redirect_stdout
from io import StringIO

RAIZ=Path(__file__).resolve().parents[2]
FILA=json.loads((RAIZ/'hadoop/datos_muestra/lecturas.jsonl').read_text().splitlines()[0])


class Contrato(unittest.TestCase):
    def test_decimal_negativo_y_ceros_identificador(self):
        f={**FILA,'sensor_id':'0001','zona_id':'0002','valor':'-999999999999.123456'}
        r=normalizar(f)
        self.assertEqual(r['valor'],Decimal('-999999999999.123456'))
        self.assertEqual((r['sensor_id'],r['zona_id']),('0001','0002'))

    def test_no_float_ni_exponente_ni_no_finitos_ni_redondeo(self):
        for v in [1.25,'1e2','NaN','Infinity','-Infinity','1.1234567','1000000000000','01.2']:
            with self.subTest(v=v),self.assertRaises(ValueError):normalizar({**FILA,'valor':v})

    def test_nulos_requeridos_todos(self):
        for k in FILA:
            with self.subTest(k=k),self.assertRaises(ValueError):normalizar({**FILA,k:None})

    def test_columnas_requeridas_todas(self):
        for k in FILA:
            f=dict(FILA);del f[k]
            with self.subTest(k=k),self.assertRaises(ValueError):normalizar(f)

    def test_textos_vacios_y_blancos(self):
        for k in ['lectura_id','sensor_id','zona_id','tipo_sensor','variable','unidad','fuente']:
            for v in ['', ' \t ']:
                with self.subTest(k=k,v=v),self.assertRaises(ValueError):normalizar({**FILA,k:v})

    def test_sintetico_exige_booleano(self):
        for v in [0,1,'false','true',None]:
            with self.subTest(v=v),self.assertRaises(ValueError):normalizar({**FILA,'sintetico':v})

    def test_utc_y_precision_microsegundos(self):
        r=normalizar({**FILA,'fecha_utc':'2024-12-31T23:59:59.999999Z'})
        self.assertEqual(r['fecha_utc'],datetime(2024,12,31,23,59,59,999999,tzinfo=timezone.utc))
        for f in ['2025-01-01','2025-01-01T00:00:00','2025-02-30T00:00:00Z','2025-01-01T00:00:00.1234567Z']:
            with self.subTest(f=f),self.assertRaises(ValueError):normalizar({**FILA,'fecha_utc':f})

    def test_coordenadas_opcionales_y_rangos(self):
        self.assertIsNone(normalizar(FILA)['latitud'])
        self.assertEqual(normalizar({**FILA,'latitud':'90','longitud':'-180'})['latitud'],Decimal(90))
        with self.assertRaises(ValueError):normalizar({**FILA,'latitud':'90.000001'})

    def test_evento_ref_opcional(self):
        f=json.loads((RAIZ/'hadoop/datos_muestra/eventos.jsonl').read_text().splitlines()[0])
        self.assertIsNone(normalizar(f,'eventos')['lectura_id'])
        del f['categoria']
        with self.assertRaises(ValueError):normalizar(f,'eventos')

    def test_snapshot_id_no_inyeccion(self):
        for x in ['','../x','ABC','x;drop','x-1','x'*51]:
            with self.subTest(x=x),self.assertRaises(ValueError):identificador(x)

    def test_parametros_limites_offsets_y_naturaleza(self):
        p=parametros('fixture',desde='2025-01-01T00:00:00-06:00',hasta='2025-01-02T00:00:00Z',sintetico=False)
        self.assertEqual(p['desde'],'2025-01-01 06:00:00.000000');self.assertEqual(p['sintetico'],'false')
        for a in [{'desde':'2025-01-01'},{'desde':'2025-01-02T00:00:00Z','hasta':'2025-01-01T00:00:00Z'},
                  {'zona_id':"x';drop"},{'zona_id':'x\\y'},{'zona_id':'${env:HOME}'},{'sintetico':'false'}]:
            with self.subTest(a=a),self.assertRaises(ValueError):parametros('fixture',**a)


class Publicacion(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='smartcity-hadoop-test-');self.raiz=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()
    def crear(self,filas,salida='datos',**kw):
        return crear_snapshot(((json.dumps(f,ensure_ascii=False),f) for f in filas),iter(()),self.raiz/salida,'prueba',{'tipo':'fixture'},**kw)

    def test_entrada_vacia_conserva_esquema(self):
        m=self.crear([])
        self.assertEqual(m['lecturas']['validos'],0)
        p=pq.ParquetFile(self.raiz/'datos/curated/lecturas/datos.parquet')
        self.assertEqual(p.metadata.num_rows,0);self.assertIn('lectura_id',p.schema_arrow.names)

    def test_carga_revalida_esquema_y_nulos(self):
        self.crear([FILA])
        archivo=self.raiz/'datos/curated/lecturas/datos.parquet'
        self.assertEqual(validar_parquet(archivo,'lecturas'),1)
        r=normalizar(FILA);r['sensor_id']=None
        pq.write_table(pa.Table.from_pylist([r],schema=LECTURAS),self.raiz/'nulo.parquet')
        with self.assertRaisesRegex(ValueError,'Nulo'):validar_parquet(self.raiz/'nulo.parquet','lecturas')
        pq.write_table(pa.table({'sensor_id':['A']}),self.raiz/'incompatible.parquet')
        with self.assertRaisesRegex(ValueError,'Esquema'):validar_parquet(self.raiz/'incompatible.parquet','lecturas')

    def test_archivo_alterado_no_llega_a_hdfs(self):
        from unittest.mock import MagicMock
        self.crear([FILA]);c=MagicMock()
        (self.raiz/'datos/raw/lecturas/datos.jsonl').write_text('alterado\n')
        with self.assertRaisesRegex(ValueError,'SHA-256'):cargar(c,self.raiz/'datos')
        self.assertEqual(c.mock_calls,[])

    def test_duplicado_id_falla_y_no_publica(self):
        with self.assertRaises(ValueError):self.crear([FILA,FILA])
        m=json.loads((self.raiz/'datos/manifiesto.json').read_text())
        self.assertEqual(m['estado'],'FALLIDO');self.assertEqual(m['lecturas']['duplicados_id'],1)

    def test_duplicado_natural_exige_decision_y_no_se_elimina(self):
        otra={**FILA,'lectura_id':'otro:ID'}
        with self.assertRaises(ValueError):self.crear([FILA,otra])
        m=self.crear([FILA,otra],salida='aceptado',permitir_repeticiones=True)
        self.assertEqual(m['lecturas']['validos'],2)
        self.assertEqual(m['lecturas']['repeticiones_naturales'],1)
        self.assertEqual(pq.ParquetFile(self.raiz/'aceptado/curated/lecturas/datos.parquet').metadata.num_rows,2)

    def test_rechazo_nulo_preserva_raw(self):
        f={**FILA,'sintetico':None}
        with self.assertRaises(ValueError):self.crear([f])
        self.assertEqual(json.loads((self.raiz/'datos/raw/lecturas/datos.jsonl').read_text())['sintetico'],None)
        self.assertIn('sintetico',(self.raiz/'datos/raw/lecturas/rechazos.jsonl').read_text())

    def test_repetir_destino_no_sobrescribe(self):
        self.crear([FILA]);h=sha256(self.raiz/'datos/manifiesto.json')
        with self.assertRaises(FileExistsError):self.crear([])
        self.assertEqual(h,sha256(self.raiz/'datos/manifiesto.json'))

    def test_json_invalido_y_campos_repetidos_se_rechazan_con_raw(self):
        f=self.raiz/'invalido.jsonl';f.write_text('{"sensor_id":"A","sensor_id":"B"}\n\n{invalido}\n')
        with self.assertRaises(ValueError):
            crear_snapshot(leer_jsonl(f),iter(()),self.raiz/'rechazado','prueba',{'tipo':'fixture'})
        m=json.loads((self.raiz/'rechazado/manifiesto.json').read_text())
        self.assertEqual(m['lecturas']['origen'],3);self.assertEqual(m['lecturas']['rechazados'],3)
        self.assertEqual((self.raiz/'rechazado/raw/lecturas/datos.jsonl').read_text(),f.read_text())

    def test_fixture_referencia_con_resultados_conocidos(self):
        crear_snapshot(leer_jsonl(RAIZ/'hadoop/datos_muestra/lecturas.jsonl'),leer_jsonl(RAIZ/'hadoop/datos_muestra/eventos.jsonl'),
                       self.raiz/'fixture','fixture',{'tipo':'sintético'})
        p=parametros('fixture')
        self.assertEqual([r[-1] for r in referencia(self.raiz/'fixture','H01',p)],['3','3','2','2','2'])
        self.assertEqual(referencia(self.raiz/'fixture','H02',p)[0][:2],['DEMO-SA','3'])
        self.assertEqual([Decimal(r[-1]) for r in referencia(self.raiz/'fixture','H03',p)],[Decimal(15),Decimal(59)])
        self.assertEqual([r[-1] for r in referencia(self.raiz/'fixture','H04',p)],['2','1'])
        self.assertEqual(len(referencia(self.raiz/'fixture','H05',p)),9)
        p=parametros('fixture','2025-01-01T00:00:00Z','2025-01-02T00:00:00Z')
        self.assertEqual(sum(int(r[-1]) for r in referencia(self.raiz/'fixture','H05',p)),8)


class PostgreSQL(unittest.TestCase):
    def fila(self):return dict(zip(COLUMNAS,['-9223372036854775807','00001','00002','particulas','pm25',
         Decimal('-1.123456'),'µg/m³',datetime(2025,1,1,tzinfo=timezone.utc),'EPA AQS hourly 2025',False,None,None]))
    def test_mapeo_id_decimal_y_utc(self):
        r=mapear(self.fila());self.assertEqual(r['lectura_id'],'postgres:public.medicion:bigint:-9223372036854775807')
        self.assertEqual(r['valor'],'-1.123456');self.assertEqual(r['sensor_id'],'00001')
        self.assertEqual(r['fecha_utc'],'2025-01-01T00:00:00.000000Z')
    def test_sintetico_desconocido_no_se_inventa(self):
        f=self.fila();f['sintetico']=None;r=mapear(f)
        self.assertIsNone(r['sintetico'])
        with self.assertRaises(ValueError):normalizar(r)
    def test_bigint_psycopg_y_no_float_ni_bool(self):
        f=self.fila();f['id_observacion']=9223372036854775807
        self.assertTrue(mapear(f)['lectura_id'].endswith(':9223372036854775807'))
        for v in [1.0,True,9223372036854775808]:
            f['id_observacion']=v
            with self.assertRaises(ValueError):mapear(f)
    def test_view_incompatible_rechazada(self):
        f=self.fila();del f['unidad']
        with self.assertRaises(ValueError):mapear(f)


class MongoDB(unittest.TestCase):
    def test_bson_exactitud_y_namespace_sin_servidor(self):
        from bson import ObjectId
        from bson.decimal128 import Decimal128
        from unittest.mock import MagicMock
        col=MagicMock();col.database.name='origen';col.name='lecturas'
        doc={**FILA,'_id':ObjectId('000000000000000000000001'),
             'valor':Decimal128('-0.125000'),'latitud':Decimal128('9.000001'),
             'fecha_utc':datetime(2025,1,1,tzinfo=timezone.utc)}
        col.find.return_value.sort.return_value=iter([doc])
        raw,r=next(filas_mongo(col,'lecturas'))
        self.assertEqual(r['lectura_id'],'mongo:origen.lecturas:objectid:000000000000000000000001')
        self.assertEqual(normalizar(r)['latitud'],Decimal('9.000001'))
        self.assertIn('$numberDecimal',raw)


class InfraestructuraEstatica(unittest.TestCase):
    def test_replicacion_no_confunde_unhealthy_ni_ubicaciones_repetidas(self):
        sano='Status: HEALTHY\n0. bloque Live_repl=2 [DatanodeInfoWithStorage[dn1:9866,DS-1,DISK], DatanodeInfoWithStorage[dn2:9866,DS-2,DISK]]'
        self.assertEqual(replicacion(sano),1)
        for malo in [sano.replace('HEALTHY','UNHEALTHY'),sano.replace('dn2:9866','dn1:9866'),
                     sano.replace('Live_repl=2','Live_repl=20'),'Status: HEALTHY\n']:
            with self.subTest(malo=malo),self.assertRaises(ValueError):replicacion(malo)
    def test_sql_dbeaver_no_necesita_cluster_y_expande_parametros(self):
        salida=StringIO()
        with patch('sys.argv',['hive','H05','--snapshot-id','fixture','--solo-sql']), \
             patch('hadoop.hive.Cluster',side_effect=AssertionError('No debe conectar')),redirect_stdout(salida):
            hive_main()
        self.assertIn('smartcity_fixture',salida.getvalue())
        self.assertNotIn('${hivevar:',salida.getvalue())
    def test_entorno_nativo_no_activa_debug_y_aisla_pid(self):
        with tempfile.TemporaryDirectory(prefix='smartcity-cluster-test-') as tmp, patch.dict('os.environ',{
            'SMARTCITY_BACKEND':'local','SMARTCITY_HADOOP_RUNTIME':tmp+'/runtime',
            'SMARTCITY_HADOOP_STATE':tmp+'/estado','SMARTCITY_EVIDENCIA':tmp+'/evidencia','DEBUG':'WARN'}):
            c=Cluster();a=c.entorno('datanode1');b=c.entorno('datanode2')
            self.assertNotIn('DEBUG',a);self.assertNotEqual(a['HADOOP_PID_DIR'],b['HADOOP_PID_DIR'])
    def test_compose_aislamiento_volumenes_y_loopback(self):
        m=yaml.safe_load((RAIZ/'hadoop/compose.yaml').read_text())
        servicios=m['services'];self.assertEqual(set(servicios),{'namenode','datanode1','datanode2','metastore','hiveserver2'})
        self.assertNotEqual(servicios['datanode1']['volumes'],servicios['datanode2']['volumes'])
        for s in servicios.values():
            self.assertFalse(s.get('privileged',False))
            self.assertTrue(all(p.startswith('127.0.0.1:') for p in s.get('ports',[])))
    def test_xml_real_y_replicacion(self):
        valores={}
        for f in (RAIZ/'hadoop/config').glob('*.xml'):
            valores.update({p.findtext('name'):p.findtext('value') for p in ET.parse(f).getroot()})
        self.assertEqual(valores['dfs.replication'],'2');self.assertTrue(valores['fs.defaultFS'].startswith('hdfs://'))
        self.assertEqual(valores['hive.execution.engine'],'mr')


if __name__=='__main__':unittest.main()
