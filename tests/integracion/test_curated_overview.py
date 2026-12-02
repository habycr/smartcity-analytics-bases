import unittest
from decimal import Decimal
from datetime import datetime, timezone
import pandas as pd
from app.adapters.curated import summarize, READ
from app.contracts import Filters

class CuratedOverview(unittest.TestCase):
    def data(self):
        now=datetime(2025,1,1,tzinfo=timezone.utc)
        rows=[]
        for i,(var,unit,val,src,syn) in enumerate([
            ('pm25','µg/m³','5','EPA',False),('pm25','µg/m³','10','SIM',True),
            ('temperatura','°C','20','NOAA',False),('vehiculos','vehículos','15','SIM',True),
            ('energia_intervalo','kWh','40','SIM',True),('energia_intervalo','kWh','60','SIM',True)]):
            rows.append(dict(lectura_id=str(i),sensor_id=var,zona_id='Z',tipo_sensor='t',variable=var,valor=Decimal(val),unidad=unit,fecha_utc=now,fuente=src,sintetico=syn,latitud=None,longitud=None))
        return pd.DataFrame(rows,columns=READ)
    def aux(self):
        return (pd.DataFrame(columns=['evento_id','sensor_id','categoria']),
            pd.DataFrame([{'alerta_id':'a','sensor_id':'pm25','variable':'pm25'}]),
            pd.DataFrame([{'incidente_id':'i','sensor_id':'vehiculos','categoria':'Movilidad'}]))
    def test_mixed_never_averages_pm(self):
        r=summarize(self.data(),*self.aux(),Filters())
        self.assertNotIn('pm25',r['values'])
        self.assertEqual(r['values']['temperatura'],Decimal('20'))
        self.assertEqual(r['values']['energia_intervalo'],Decimal('100'))
        self.assertEqual(r['values']['vehiculos'],Decimal('15'))
    def test_simulated(self):
        f=self.data();r=summarize(f[f.sintetico],*self.aux(),Filters(naturaleza='sintetico'),previous=Decimal('80'))
        self.assertEqual(r['values']['pm25'],Decimal('10'))
        self.assertEqual(r['values']['variacion'],Decimal('25'))
        self.assertEqual(r['values']['incidentes'],1)
        self.assertEqual(r['values']['alertas'],1)
        self.assertNotIn('activos',r['values'])
    def test_empty(self):
        r=summarize(self.data().iloc[:0],*self.aux(),Filters(naturaleza='desconocido'))
        self.assertFalse(r['values']);self.assertFalse(r['series'])
