"""El control de un escaneo conserva filtros y resultados del oráculo anterior."""
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq
from app.contracts import Filters
from cierre.hive_dashboard import all_references
from hadoop.referencia import referencia

class HiveControlTests(unittest.TestCase):
    def test_limites_origen_y_naturaleza_contra_oraculo_previo(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);common=dict(sensor_id='S',zona_id='Z',fuente='F',sintetico=False)
            dt=lambda day:datetime(2025,1,day,tzinfo=timezone.utc)
            rows=[dict(common,fecha_utc=dt(1),variable='temperatura',tipo_sensor='T',unidad='°C',valor=Decimal('2.000000')),
                  dict(common,fecha_utc=dt(2),variable='temperatura',tipo_sensor='T',unidad='°C',valor=Decimal('8.000000')),
                  dict(common,fuente='SIM',sintetico=True,fecha_utc=dt(1),variable='pm25',tipo_sensor='P',unidad='µg/m³',valor=Decimal('3.000000'))]
            for name,data in [('lecturas',rows),('eventos',[{k:r[k] for k in ('sensor_id','zona_id','fuente','sintetico','fecha_utc')} for r in rows])]:
                folder=root/'curated'/name;folder.mkdir(parents=True)
                pq.write_table(pa.Table.from_pylist(data),folder/'part-00000.parquet')
            filters=dict(todos=Filters(),limite=Filters(desde=dt(1),hasta=dt(2)),sim=Filters(fuente='SIM',naturaleza='sintetico',variable='pm25',tipo='P'),vacio=Filters(zona='AUSENTE'))
            actual=all_references(root,filters)
            self.assertEqual(actual['limite']['H01'],[['S','F','false','1'],['S','SIM','true','1']])
            self.assertEqual(actual['limite']['H03'],[['°C','F','false','1','2.0000000000']])
            for name,f in filters.items():
                for q in ('H01','H02','H03','H04','H05'):
                    with self.subTest(filtro=name,consulta=q):
                        params=dict(desde=f.desde.isoformat() if f.desde else None,hasta=f.hasta.isoformat() if f.hasta else None,zona_id=f.zona,fuente=f.fuente,sintetico={'real':'false','sintetico':'true'}.get(f.naturaleza),variable=f.variable if q!='H04' else None,tipo_sensor=f.tipo if q!='H04' else None)
                        self.assertEqual(actual[name][q],referencia(root,q,params))
