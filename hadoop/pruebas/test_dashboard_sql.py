"""El validador de Fabio se importa intacto; estas pruebas no acreditan red."""
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET

from app.adapters import hive
from app.config import Config
from hadoop.cluster import RAIZ


class ContratoDashboardHive(unittest.TestCase):
    def setUp(self):
        self.config = Config(hive_query_dir=RAIZ/'hadoop/hive/dashboard')

    def test_cinco_sql_aceptados_por_validador_original(self):
        for q in ('H01','H02','H03','H04','H05'):
            with self.subTest(consulta=q):
                sql, bindings = hive._query(self.config, q)
                self.assertTrue({'limit','offset','desde','hasta','zona','fuente','naturaleza'} <= bindings)
                self.assertNotIn('${', sql)
                self.assertFalse(sql.rstrip().endswith(';'))  # Thrift Hive 4 rechaza el delimitador final.
                self.assertNotIn('smartcity_fixture', sql)
                self.assertNotIn('smartcity_epa', sql)

    def test_dimensiones_solo_en_tablas_que_las_tienen(self):
        self.assertEqual(hive.supported_filters(self.config, 'H04'),
                         {'desde','hasta','zona','fuente','naturaleza'})
        for q in ('H01','H02','H03','H05'):
            self.assertEqual(hive.supported_filters(self.config, q),
                             {'desde','hasta','zona','fuente','naturaleza','variable','tipo'})

    def test_transporte_y_expansion_compatibles_con_parametros(self):
        props = {p.findtext('name'): p.findtext('value') for p in
                 ET.parse(RAIZ/'hadoop/config/hive-site.xml').getroot().findall('property')}
        self.assertEqual(props['hive.server2.authentication'], 'NOSASL')
        self.assertEqual(props['hive.variable.substitute'], 'false')


if __name__ == '__main__': unittest.main()
