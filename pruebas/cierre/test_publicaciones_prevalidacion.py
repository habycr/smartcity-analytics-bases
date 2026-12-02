import json
from pathlib import Path
import tempfile
import unittest
from cierre.publicar_hdfs import prepare

class PublicacionPrevalidacionTest(unittest.TestCase):
    def test_mapa_incompleto_no_se_publica(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'aprobados.json').write_text('{}')
            with self.assertRaisesRegex(ValueError,'diez'):prepare(root,'snapshot')
    def test_misma_ejecucion_para_dos_consultas_rechazada(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/'aprobados.json').write_text(json.dumps({f'S{i:02}':'run' for i in range(1,11)}))
            with self.assertRaisesRegex(ValueError,'distinto'):prepare(root,'snapshot')
    def test_run_fuera_de_raiz_rechazado_antes_de_lectura(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);m={f'S{i:02}':f'run{i}' for i in range(1,11)};m['S02']='../escape'
            (root/'aprobados.json').write_text(json.dumps(m))
            with self.assertRaisesRegex(ValueError,'run_id'):prepare(root,'snapshot')
