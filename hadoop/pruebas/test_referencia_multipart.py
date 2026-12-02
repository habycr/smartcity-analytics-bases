from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq
from hadoop.referencia import referencia

class MultipartTest(unittest.TestCase):
    def test_partes_concilian_con_layout_historico(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);folder=root/'curated/lecturas';folder.mkdir(parents=True)
            data=pa.Table.from_pylist([dict(sensor_id='s',zona_id='Z',fecha_utc=datetime(2025,1,1,tzinfo=timezone.utc),fuente='SIM',sintetico=True,variable='temperatura',unidad='°C',valor=Decimal('1.125000'))])
            pq.write_table(data,folder/'datos.parquet');single=referencia(root,'H01',{})
            (folder/'datos.parquet').rename(folder/'part-0.parquet');pq.write_table(data,folder/'part-1.parquet')
            self.assertEqual(single,[['s','SIM','true','1']]);self.assertEqual(referencia(root,'H01',{}),[['s','SIM','true','2']])
            self.assertEqual(referencia(root,'H03',{}),[['°C','SIM','true','2','1.1250000000']])
    def test_layout_ambiguo_no_duplica(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);folder=root/'curated/lecturas';folder.mkdir(parents=True)
            for name in ('datos.parquet','part-0.parquet'):pq.write_table(pa.table({'x':[1]}),folder/name)
            with self.assertRaisesRegex(ValueError,'ambiguo'):referencia(root,'H01',{})
