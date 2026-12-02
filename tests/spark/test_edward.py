import json,tempfile,unittest,importlib.util
from pathlib import Path
from etl.fixture import create
from etl.fuentes import simulate,noaa,STATION
from etl.export_mongo import digest
from app.adapters.mongo import _COLLECTIONS,_criteria,_pipeline
from app.contracts import Filters

class TestBase(unittest.TestCase):
    def test_fixture(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'raw';m=create(p)
            self.assertEqual(m['archivos']['lecturas.jsonl']['filas'],7)
            self.assertEqual(digest(p/'lecturas.jsonl'),m['archivos']['lecturas.jsonl']['sha256'])
            with self.assertRaises(FileExistsError):create(p)
    def test_synthetic(self):
        a=list(simulate(days=1));b=list(simulate(days=1))
        self.assertEqual(a,b);self.assertTrue(all(r['sintetico'] for r in a));self.assertEqual(len({r['registro_id'] for r in a}),len(a))
        self.assertEqual({r['fecha_utc'][:4] for r in a},{'2024','2025'})
        self.assertEqual(len([r for r in a if r['coleccion']=='lecturas']),960)
    def test_noaa(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'sample.csv';p.write_text('STATION,DATE,LATITUDE,LONGITUDE,TMP,DEW\n'+STATION+',2025-01-01T00:00:00,40.77,-73.88,"+0100,1","+0050,1"\n',encoding='utf-8');rows=list(noaa(p));self.assertEqual(len(rows),2);self.assertEqual(rows[0]['valor'],'10');self.assertFalse(rows[0]['sintetico']);self.assertEqual(rows[0]['fecha_utc'],'2025-01-01T00:00:00Z')
    def test_mongo_contract(self):
        from datetime import datetime,timezone
        f=Filters(desde=datetime(2025,1,1,tzinfo=timezone.utc),hasta=datetime(2025,2,1,tzinfo=timezone.utc),variable='pm25',naturaleza='real')
        self.assertEqual(set(_COLLECTIONS),{f'Q{i:02}' for i in range(1,11)})
        for q,c in _COLLECTIONS.items():
            match,ignored=_criteria(q,c,f,{'sensor_id':'s','unidad':'µg/m³'})
            self.assertEqual(match['sintetico'],False);self.assertIn('$gte',match['fecha_utc'])
            if q in ('Q03','Q05','Q06','Q07','Q08','Q09'):
                self.assertEqual(_pipeline(q,match,10,0)[-1],{'$limit':10})

@unittest.skipUnless(importlib.util.find_spec('pyspark'),'PySpark no instalado')
class TestSpark(unittest.TestCase):
    def test_pipeline(self):
        from spark.etl import session,run
        from spark.consultas.S02 import distribucion_geografica
        from spark.consultas.S08 import agrupamiento_categorias
        from spark.consultas.S01 import sensores_mas_informacion
        s=session()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp);create(p/'raw');m=run(s,(p/'raw').as_uri(),p/'out')
                r=m['colecciones']['lecturas'];self.assertEqual([r[k] for k in ('entrada','aceptados','rechazados','duplicados')],[7,2,4,1])
                df=s.read.parquet((p/'out/curated/lecturas').as_uri());self.assertEqual(df.count(),2);self.assertEqual(df.where('valor < 0').count(),1);self.assertEqual(sum(x.cantidad_lecturas for x in sensores_mas_informacion(df).collect()),2)
                events=s.read.parquet((p/'out/curated/eventos').as_uri());self.assertEqual(distribucion_geografica(events).first().cantidad_eventos,2);self.assertEqual(agrupamiento_categorias(events).first().cantidad_eventos,2)
                with self.assertRaises(FileExistsError):run(s,(p/'raw').as_uri(),p/'out')
        finally:s.stop()
if __name__=='__main__':unittest.main()
