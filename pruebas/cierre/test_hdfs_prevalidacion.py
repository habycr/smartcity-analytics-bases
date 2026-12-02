import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock
from etl.fixture import create
from etl.hdfs import push_raw

class PrevalidacionTest(unittest.TestCase):
    def test_hash_alterado_no_reserva_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'raw';create(root)
            with (root/'lecturas.jsonl').open('a') as f:f.write('{}\n')
            c=Mock()
            with self.assertRaisesRegex(ValueError,'RAW alterado'):push_raw(c,root,'test_nuevo')
            c.hdfs.assert_not_called();c.subir.assert_not_called()

    def test_manifest_incompleto_no_reserva_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/'raw';create(root);p=root/'manifiesto.json'
            m=json.loads(p.read_text());del m['archivos']['eventos.jsonl'];p.write_text(json.dumps(m))
            c=Mock()
            with self.assertRaisesRegex(ValueError,'RAW incompleto'):push_raw(c,root,'test_nuevo')
            c.hdfs.assert_not_called()

    def test_identificador_directo_invalido(self):
        c=Mock()
        with self.assertRaises(ValueError):push_raw(c,'no-existe','../escape')
        c.hdfs.assert_not_called()
