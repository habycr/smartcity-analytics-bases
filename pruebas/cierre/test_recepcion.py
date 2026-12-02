import hashlib
from pathlib import Path
import tarfile
import tempfile
import unittest
from cierre.recepcion import inspect, extract

class RecepcionTest(unittest.TestCase):
    def fixture(self, root, name='ok.txt', link=False):
        p=root/'data.tar.gz'
        with tarfile.open(p,'w:gz') as t:
            m=tarfile.TarInfo(name)
            if link: m.type=tarfile.SYMTYPE; m.linkname='/etc/passwd'
            t.addfile(m)
        return p, hashlib.sha256(p.read_bytes()).hexdigest()

    def test_hash_incorrecto(self):
        with tempfile.TemporaryDirectory() as tmp:
            p,h=self.fixture(Path(tmp))
            with self.assertRaisesRegex(ValueError,'SHA-256'):inspect(p,'0'*64)

    def test_rutas_peligrosas(self):
        for name in ['/absoluta','../escape','ok/../../escape','C:/escape','a\\escape']:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as tmp:
                p,h=self.fixture(Path(tmp),name)
                with self.assertRaises(ValueError): inspect(p,h)

    def test_enlace_rechazado(self):
        with tempfile.TemporaryDirectory() as tmp:
            p,h=self.fixture(Path(tmp),link=True)
            with self.assertRaises(ValueError): inspect(p,h)

    def test_extraccion_exclusiva(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p,h=self.fixture(root);out=root/'salida'
            info=extract(p,out,h,reserve=0)
            self.assertTrue((out/'ok.txt').is_file())
            self.assertEqual(info['miembros'],[{'nombre':'ok.txt','bytes':0}])
            with self.assertRaises(FileExistsError):extract(p,out,h,reserve=0)

if __name__=='__main__':unittest.main()
