"""Regresiones nuevas, independientes de las pruebas históricas de Fabio."""
from datetime import datetime,timezone
from decimal import Decimal
import unittest
from pyspark.sql import functions as F,types as T
from spark.etl import session
from spark.consultas.S02 import distribucion_geografica
from spark.consultas.S08 import agrupamiento_categorias

class EventosCierreTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.s=session()
    @classmethod
    def tearDownClass(cls):cls.s.stop()
    def data(self):
        schema='evento_id string,sensor_id string,zona_id string,categoria string,severidad string,fecha_utc timestamp,fuente string,sintetico boolean,latitud decimal(9,6),longitud decimal(9,6)'
        t=datetime(2025,1,1,tzinfo=timezone.utc)
        return self.s.createDataFrame([('e1','s','Z','C','critica',t,'SIM',True,None,None),('e2','s','A','C','critica',t.replace(hour=1),'SIM',True,Decimal('1'),Decimal('2'))],schema)
    def test_conteos_y_coordenadas_nulas(self):
        d=self.data();geo=distribucion_geografica(d).collect();cat=agrupamiento_categorias(d).collect()
        self.assertEqual([(r.zona_id,r.cantidad_eventos) for r in geo],[('A',1),('Z',1)])
        self.assertIsNone(geo[1].latitud)
        self.assertEqual((cat[0].cantidad_eventos,cat[0].cantidad_zonas),(2,2))
    def test_fechas_filtros_y_vacio(self):
        d=self.data();kwargs=dict(desde='2025-01-01T00:00:00Z',hasta='2025-01-01T01:00:00Z',sintetico=True,fuente='SIM',zona_id='Z')
        self.assertEqual(distribucion_geografica(d,**kwargs).first().cantidad_eventos,1)
        self.assertEqual(agrupamiento_categorias(d,sintetico=False).count(),0)
        self.assertEqual(distribucion_geografica(d.limit(0)).count(),0)
    def test_duplicados_no_se_ocultan(self):
        d=self.data()
        for fn in (distribucion_geografica,agrupamiento_categorias):
            with self.assertRaisesRegex(ValueError,'duplicado'):fn(d.unionByName(d))
    def test_nulos_y_columnas_antes_de_filtros(self):
        d=self.data()
        with self.assertRaisesRegex(ValueError,'Columna'):distribucion_geografica(d.drop('evento_id'))
        with self.assertRaisesRegex(ValueError,'nulos'):agrupamiento_categorias(d.withColumn('fuente',F.lit(None).cast('string')),zona_id='no-existe')
        with self.assertRaisesRegex(ValueError,'coordenadas'):distribucion_geografica(d.withColumn('latitud',F.lit(91).cast('decimal(9,6)')))
    def test_parametros_invalidos(self):
        d=self.data()
        with self.assertRaises(ValueError):distribucion_geografica(d,sintetico='false')
        with self.assertRaises(ValueError):agrupamiento_categorias(d,desde='2025-02-01T00:00:00Z',hasta='2025-01-01T00:00:00Z')

if __name__=='__main__':unittest.main()
