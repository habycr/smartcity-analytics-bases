"""Publicador real con agregados Spark Ubuntu, idempotencia y rollback SQL.

Solo clúster privado de cierre con socket propio. No cambia las publicaciones
originales; para fallos usa metadatos en memoria y un rol privado de prueba nuevo.
"""
import argparse
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
from uuid import uuid4
import psycopg2
from psycopg2 import sql
from app.adapters.spark import validated_batches
from postgres.publicar_spark import publicar_run,_store,_exact


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--socket',required=True,type=Path);p.add_argument('--runs',required=True,type=Path);p.add_argument('--salida',required=True,type=Path);a=p.parse_args()
    if not a.socket.is_absolute() or not (a.socket/'data/PG_VERSION').is_file():p.error('Clúster privado requerido')
    if a.salida.exists():p.error('Evidencia debe ser nueva')
    dsn=f'host={a.socket} port=55442 dbname=postgres user=';cases=[]
    def require(b,m):
        if not b:raise AssertionError(m)
    def case(name,fn):
        try:detail=fn();cases.append(dict(caso=name,estado='PASS',detalle=detail))
        except Exception as e:cases.append(dict(caso=name,estado='FAIL',error=str(e)))
        a.salida.write_text(json.dumps(dict(casos=cases),default=str,ensure_ascii=False,indent=2));print(cases[-1]['estado'],name,flush=True)
    approved=json.loads((a.runs/'aprobados.json').read_text())
    with closing(psycopg2.connect(dsn+'cierre_publicador')) as writer:
        for query in ('S01','S03','S04','S05','S06','S09','S10'):
            def publish(query=query):
                folder=a.runs/approved[query]
                require(publicar_run(folder,writer),'Primera publicación no insertó')
                require(not publicar_run(folder,writer),'Repetición no fue idempotente')
                manifest,_,batches,_=validated_batches(folder,None,'Conectado')
                expected=[{k:_exact(v) for k,v in row.items()} for batch in batches for row in batch.to_pylist()]
                with writer,writer.cursor() as cur:
                    cur.execute('SELECT datos FROM dashboard_spark.agregado WHERE run_id=%s',(manifest['run_id'],));actual=[row[0] for row in cur]
                norm=lambda rows:sorted(json.dumps(r,sort_keys=True,ensure_ascii=False,allow_nan=False) for r in rows)
                require(norm(actual)==norm(expected),'Contenido PostgreSQL distinto de Parquet Spark')
                return dict(run_id=manifest['run_id'],filas=len(actual),snapshot_id=manifest['snapshot_id'],idempotente=True,contenido_exacto=True)
            case('publicacion_real/'+query,publish)
        manifest,_,batches,_=validated_batches(a.runs/approved['S01'],None,'Conectado')
        rows=[{k:_exact(v) for k,v in row.items()} for batch in batches for row in batch.to_pylist()]
        def changed():
            altered=deepcopy(rows);altered[0]['cantidad_lecturas']+=1
            with writer,writer.cursor() as cur:
                cur.execute('SELECT sha256 FROM dashboard_spark.ejecucion WHERE run_id=%s',(manifest['run_id'],));before=cur.fetchone()
            try:_store(writer,manifest,altered)
            except ValueError:pass
            else:raise AssertionError('Mismo run con datos distintos aceptado')
            with writer,writer.cursor() as cur:
                cur.execute('SELECT sha256 FROM dashboard_spark.ejecucion WHERE run_id=%s',(manifest['run_id'],));require(cur.fetchone()==before,'Cambió el fingerprint publicado')
            return 'Colisión rechazada; fingerprint original conservado'
        case('run_modificado_rechazado',changed)
        def permissions():
            with writer,writer.cursor() as cur:
                cur.execute("SELECT has_table_privilege(current_user,'public.medicion','INSERT'),has_table_privilege(current_user,'public.medicion','UPDATE'),has_table_privilege(current_user,'public.medicion','DELETE')")
                require(cur.fetchone()==(False,False,False),'Publicador puede escribir mediciones')
            return 'Publicador no puede INSERT/UPDATE/DELETE en mediciones'
        case('publicador_separado_de_mediciones',permissions)
    def rollback():
        role='cierre_fallo_'+uuid4().hex[:12];run='rollback-cierre-'+uuid4().hex[:12]
        # El propietario y el socket son EXCLUSIVAMENTE los de la instancia nueva.
        with closing(psycopg2.connect(dsn+'cierre_owner')) as owner:
            with owner,owner.cursor() as cur:
                cur.execute(sql.SQL('CREATE ROLE {} LOGIN').format(sql.Identifier(role)))
                cur.execute(sql.SQL('GRANT USAGE ON SCHEMA dashboard_spark TO {}').format(sql.Identifier(role)))
                cur.execute(sql.SQL('GRANT SELECT ON ALL TABLES IN SCHEMA dashboard_spark TO {}').format(sql.Identifier(role)))
                cur.execute(sql.SQL('GRANT INSERT ON dashboard_spark.ejecucion TO {}').format(sql.Identifier(role)))
        m=deepcopy(manifest);m.update(run_id=run,cantidad_resultados=1)
        with closing(psycopg2.connect(dsn+role)) as limited:
            try:_store(limited,m,rows[:1])
            except psycopg2.Error as e:require(e.pgcode=='42501','Error distinto de permiso INSERT agregado')
            else:raise AssertionError('Publicador parcial insertó agregado sin permiso')
            with limited,limited.cursor() as cur:
                cur.execute('SELECT count(*) FROM dashboard_spark.ejecucion WHERE run_id=%s',(run,));require(cur.fetchone()==(0,),'Cabecera parcial tras fallo')
        return dict(run_prueba=run,rol_privado=role,cabecera_tras_rollback=0,error_sqlstate='42501')
    case('rollback_real_despues_cabecera',rollback)
    return int(any(c['estado']=='FAIL' for c in cases))

if __name__=='__main__':raise SystemExit(main())
