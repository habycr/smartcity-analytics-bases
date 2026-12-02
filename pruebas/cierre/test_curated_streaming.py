import json
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq
from app.adapters.curated import overview,observation_volume,READ
from app.config import Config
from app.contracts import Filters

class StreamingCuratedTest(unittest.TestCase):
    def test_lotes_filtros_limites_y_kpis(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'calidad.json').write_text(json.dumps({'estado':'COMPLETADO'}))
            t=datetime(2025,1,1,tzinfo=timezone.utc)
            readings=[]
            for i,src,syn,value in [(0,'EPA',False,'10'),(1,'SIM',True,'20')]:
                readings.append(dict(lectura_id=str(i),sensor_id='s',zona_id='Z',tipo_sensor='particulas',variable='pm25',valor=Decimal(value),unidad='µg/m³',fecha_utc=t.replace(hour=i),fuente=src,sintetico=syn,latitud=Decimal('1'),longitud=Decimal('2')))
            schemas={
                'lecturas':pa.Table.from_pylist(readings),
                'alertas':pa.table({'sensor_id':pa.array([],pa.string()),'zona_id':pa.array([],pa.string()),'fecha_utc':pa.array([],pa.timestamp('us','UTC')),'fuente':pa.array([],pa.string()),'sintetico':pa.array([],pa.bool_()),'alerta_id':pa.array([],pa.string()),'variable':pa.array([],pa.string())}),
                'incidentes':pa.table({'sensor_id':pa.array([],pa.string()),'zona_id':pa.array([],pa.string()),'fecha_utc':pa.array([],pa.timestamp('us','UTC')),'fuente':pa.array([],pa.string()),'sintetico':pa.array([],pa.bool_()),'incidente_id':pa.array([],pa.string()),'categoria':pa.array([],pa.string())})}
            for name,table in schemas.items():
                d=root/'curated'/name;d.mkdir(parents=True);pq.write_table(table,d/'part-0.parquet')
            cfg=Config(spark_input=root/'curated/lecturas')
            all_data=overview(cfg,Filters());self.assertEqual(all_data['values']['mediciones'],2);self.assertNotIn('pm25',all_data['values'])
            selected=overview(cfg,Filters(desde=t,hasta=t.replace(hour=1),naturaleza='real'))
            self.assertEqual(selected['values']['mediciones'],1);self.assertEqual(selected['values']['pm25'],Decimal('10'))
            self.assertNotIn('activos',selected['values'])
            empty=overview(cfg,Filters(zona='ausente'));self.assertFalse(empty['values']);self.assertFalse(empty['map'])
            volumes,truncated=observation_volume(Filters(),cfg,'day');self.assertEqual(sum(r['cantidad'] for r in volumes),2);self.assertFalse(truncated)
