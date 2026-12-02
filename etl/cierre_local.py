"""Publicaciones finales S01-S10 sobre un ETL ya completado; sin recargar RAW."""
import argparse
import hashlib
import json
from pathlib import Path
from spark.etl import session
from spark.exportar import crear_parser_exportacion, exportar_argumentos, metadatos
from spark.cli import validar_argumentos
from spark.publicacion import leer_publicacion
from pyspark.sql import functions as F


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--etl',required=True);p.add_argument('--runs',required=True)
    p.add_argument('--snapshot-id',required=True);p.add_argument('--master',default='local[4]')
    a=p.parse_args();etl=Path(a.etl).resolve();root=Path(a.runs).resolve()
    quality_bytes=(etl/'calidad.json').read_bytes();quality=json.loads(quality_bytes)
    if quality['estado']!='COMPLETADO' or quality['colecciones']['lecturas']['aceptados']<1_000_000:
        p.error('Se requiere el ETL completo con al menos un millón de lecturas aceptadas.')
    root.mkdir(parents=True,exist_ok=True)
    if (root/'cierre.json').exists() or (root/'aprobados.json').exists():p.error('Salida ya aprobada; usa una ruta nueva.')
    marker=root/'entrada_cierre.json';identity={'etl':str(etl),'snapshot_id':a.snapshot_id,'calidad_sha256':hashlib.sha256(quality_bytes).hexdigest()}
    if marker.exists():
        if json.loads(marker.read_text(encoding='utf-8'))!=identity:raise ValueError('Salida pertenece a otra entrada')
    else:
        if any(root.iterdir()):raise ValueError('Directorio previo sin identidad de cierre')
        with marker.open('x',encoding='utf-8') as f:json.dump(identity,f)
    lectures=(etl/'curated/lecturas').as_uri();events=(etl/'curated/eventos').as_uri()
    cases={
        'S01':(lectures,[]),
        'S02':(events,['--datos','sinteticos']),
        'S03':(lectures,['--datos','reales','--variable','pm25','--granularidad','mes']),
        'S04':(lectures,['--datos','sinteticos','--zona-id','SIM-Z001','--variable-x','vehiculos','--variable-y','pm25','--granularidad','hora']),
        'S05':(lectures,['--datos','reales']),
        'S06':(lectures,['--datos','reales','--variable','temperatura','--zona-id','NOAA-72503014732','--granularidad','dia']),
        'S07':(lectures,['--datos','reales','--variable','pm25']),
        'S08':(events,['--datos','sinteticos']),
        'S09':(lectures,['--datos','reales','--variable','temperatura','--zona-id','NOAA-72503014732','--anio-base','2024','--anio-comparacion','2025']),
    }
    s=session(a.master);approval={};checks={}
    try:
        l=s.read.parquet(lectures);e=s.read.parquet(events)
        n=l.count();ne=e.count()
        if n!=quality['colecciones']['lecturas']['aceptados'] or ne!=quality['colecciones']['eventos']['aceptados']:
            raise ValueError('Conteos de Parquet no concilian con calidad.json')
        nreal=l.where(~F.col('sintetico')).count();npm=l.where((~F.col('sintetico'))&(F.col('variable')=='pm25')).count()
        nesim=e.where(F.col('sintetico')).count()
        def execute(q,run,flags):
            parser=crear_parser_exportacion()
            args=parser.parse_args(['--consulta',q,'--salida',str(root),'--run-id',run,'--snapshot-id',a.snapshot_id,'--master',a.master,*flags]);validar_argumentos(parser,args)
            folder=root/run
            if not folder.exists():
                print('Ejecutando',q,run,flush=True);exportar_argumentos(s,args)
            else:print('Validando publicación existente',run,flush=True)
            df,m=leer_publicacion(s,folder)
            params,filters=metadatos(args)
            if m['snapshot_id']!=a.snapshot_id or m['consulta']!=q or m['parametros']!=params or m['filtros']!=filters:
                raise ValueError('Publicación existente no coincide: '+run)
            if m['cantidad_resultados']<=0:raise ValueError('Sin resultados: '+run)
            return df,m
        for q,(path,flags) in cases.items():
            run=q.lower()+'-final';df,m=execute(q,run,['--entrada',path,'--formato','parquet',*flags]);proof={'filas_resultado':m['cantidad_resultados']}
            if q in {'S01','S02','S03','S05','S08'}:
                col='cantidad_eventos' if q in {'S02','S08'} else 'cantidad_lecturas'
                expected={'S01':n,'S02':nesim,'S03':npm,'S05':nreal,'S08':nesim}[q]
                actual=df.agg(F.sum(col)).first()[0]
                if actual!=expected:raise ValueError('Conteos no concilian '+q)
                proof.update(conteo=actual,esperado=expected)
            if q=='S07' and m['cantidad_resultados']!=npm:raise ValueError('S07 no cubre PM2.5 real')
            if q in {'S04','S06','S09'}:
                col={'S04':'correlacion_pearson','S06':'promedio_movil','S09':'comparable'}[q]
                condition=F.col(col) if q=='S09' else F.col(col).isNotNull()
                proof['filas_con_cobertura']=df.where(condition).count()
                if not proof['filas_con_cobertura']:raise ValueError('Sin cobertura efectiva '+q)
            checks[q]=proof;approval[q]=run;print(q,proof,flush=True)
        df,m=execute('S05','s05-perfil-movilidad',['--entrada',lectures,'--formato','parquet','--datos','sinteticos','--variable','vehiculos','--perfil-movilidad'])
        actual=df.agg(F.sum('cantidad_lecturas')).first()[0];expected=l.where(F.col('sintetico')&(F.col('variable')=='vehiculos')).count()
        if actual!=expected:raise ValueError('Perfil movilidad no concilia')
        checks['S05_perfil']={'conteo':actual,'esperado':expected}
        flags=['--publicaciones',str(root)]
        for run in approval.values():flags.extend(['--run-origen',run])
        df,m=execute('S10','s10-final',flags)
        if df.where(F.col('estado')=='COMPLETADO').count()!=9:raise ValueError('S10 no consolida nueve consultas completadas')
        approval['S10']='s10-final';checks['S10']={'consultas_completadas':9}
        report={'estado':'COMPLETADO','snapshot_id':a.snapshot_id,'lecturas':n,'eventos':ne,'controles':checks,
                'nota':'Aprobaciones técnicas de conteo/esquema; revisar interpretación y filtros antes de defender.'}
        (root/'cierre.json').write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
        (root/'aprobados.json').write_text(json.dumps(approval,indent=2),encoding='utf-8')
        print(json.dumps(report,indent=2,ensure_ascii=False))
    finally:s.stop()

if __name__=='__main__':main()
