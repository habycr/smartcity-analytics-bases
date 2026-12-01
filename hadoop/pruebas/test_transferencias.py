"""Limpieza y publicación exclusiva ante errores, sin requerir Docker."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from hadoop.cluster import Cluster


class Transferencias(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raiz = Path(self.tmp.name)
        self.origen = self.raiz / 'original'
        self.contenido = '00001 -0.125000 µg/m³\n'.encode()
        self.origen.write_bytes(self.contenido)
        self.destino = self.raiz / 'recuperado'
        self.c = object.__new__(Cluster)
        self.c.backend = 'compose'
        self.c.hdfs = Mock(return_value='hdfs-ok')
        self.c.compose = Mock(side_effect=self.compose)

    def compose(self, *args):
        if 'sha256sum' in args:
            return hashlib.sha256(self.contenido).hexdigest() + '  ' + args[-1] + '\n'
        if args[0] == 'cp' and args[1].startswith('namenode:'):
            Path(args[2]).write_bytes(self.contenido)
        return 'docker-ok'

    def remoto(self):
        llamadas = [c.args for c in self.c.compose.call_args_list if c.args[:5] == ('exec','-T','namenode','rm','-f')]
        self.assertEqual(len(llamadas), 1)
        args = llamadas[0]
        self.assertEqual(args[-2], '--')
        self.assertRegex(args[-1], r'^/data/(transfer|descarga)/[0-9a-f]{32}$')
        return args[-1]

    def test_subir_limpia_y_verifica_integridad(self):
        self.assertEqual(self.c.subir(self.origen, '/hdfs/nuevo'), 'hdfs-ok')
        remoto = self.remoto()
        self.c.hdfs.assert_called_once_with('dfs', '-put', remoto, '/hdfs/nuevo')
        self.assertEqual(self.origen.read_bytes(), self.contenido)
        self.assertTrue(any('sha256sum' in c.args for c in self.c.compose.call_args_list))

    def test_descargar_limpia_y_verifica_integridad(self):
        self.c.descargar('/hdfs/origen', self.destino)
        remoto = self.remoto()
        self.c.hdfs.assert_any_call('dfs', '-test', '-f', '/hdfs/origen')
        self.c.hdfs.assert_any_call('dfs', '-get', '/hdfs/origen', remoto)
        self.assertEqual(self.destino.read_bytes(), self.contenido)
        self.assertEqual(sorted(p.name for p in self.raiz.iterdir()), ['original','recuperado'])

    def test_hdfs_falla_y_limpia_ambas_direcciones(self):
        for operacion in ('subir', 'descargar'):
            with self.subTest(operacion=operacion):
                self.c.compose.reset_mock()
                error = RuntimeError('fallo HDFS original')
                def hdfs(*args):
                    if args[:3] == ('dfs', '-test', '-f'): return ''
                    raise error
                self.c.hdfs.side_effect = hdfs
                with self.assertRaises(RuntimeError) as salida:
                    getattr(self.c, operacion)(self.origen, self.destino)
                self.assertIs(salida.exception, error)
                self.remoto()
                self.assertFalse(self.destino.exists())

    def test_cp_parcial_falla_y_limpia_ambas_direcciones(self):
        for operacion in ('subir','descargar'):
            with self.subTest(operacion=operacion):
                self.c.compose.reset_mock()
                error = RuntimeError('fallo cp original')
                def ejecutar(*args):
                    if args[0] == 'cp':
                        if args[1].startswith('namenode:'):
                            Path(args[2]).write_bytes(b'parcial')
                        raise error
                    return self.compose(*args)
                self.c.compose.side_effect = ejecutar
                with self.assertRaises(RuntimeError) as salida:
                    getattr(self.c, operacion)(self.origen, self.destino)
                self.assertIs(salida.exception, error)
                self.remoto()
                self.assertFalse(self.destino.exists())
                self.assertEqual(list(self.raiz.iterdir()), [self.origen])

    def test_limpieza_fallida_preserva_excepcion_original(self):
        original = RuntimeError('HDFS falló')
        self.c.hdfs.side_effect = original
        def ejecutar(*args):
            if 'rm' in args:
                raise RuntimeError('limpieza falló')
            return self.compose(*args)
        self.c.compose.side_effect = ejecutar
        with self.assertRaises(RuntimeError) as salida:
            self.c.subir(self.origen, '/hdfs/nuevo')
        self.assertIs(salida.exception, original)
        self.assertIn('limpieza falló', str(original.__notes__))

    def test_limpieza_fallida_no_declara_exito(self):
        def ejecutar(*args):
            if 'rm' in args:
                raise RuntimeError('limpieza falló')
            return self.compose(*args)
        self.c.compose.side_effect = ejecutar
        with self.assertRaisesRegex(RuntimeError, 'limpieza falló'):
            self.c.subir(self.origen, '/hdfs/nuevo')

    def test_sha_incorrecto_no_publica_ni_modifica_hdfs(self):
        for operacion in ('subir','descargar'):
            with self.subTest(operacion=operacion):
                self.c.compose.reset_mock(); self.c.hdfs.reset_mock()
                def ejecutar(*args):
                    return '0'*64+'  archivo\n' if 'sha256sum' in args else self.compose(*args)
                self.c.compose.side_effect = ejecutar
                with self.assertRaisesRegex(ValueError, 'SHA-256'):
                    getattr(self.c, operacion)(self.origen, self.destino)
                self.remoto()
                self.assertFalse(self.destino.exists())
                if operacion == 'subir': self.c.hdfs.assert_not_called()

    def test_destino_ajeno_y_enlace_roto_no_sobrescribe(self):
        self.destino.write_bytes(b'ajeno')
        with self.assertRaises(ValueError): self.c.descargar('/hdfs/origen', self.destino)
        self.assertEqual(self.destino.read_bytes(), b'ajeno')
        self.destino.unlink(); self.destino.symlink_to(self.raiz/'ausente')
        with self.assertRaises(ValueError): self.c.descargar('/hdfs/origen', self.destino)
        self.c.compose.assert_not_called()

    def test_carrera_destino_no_sobrescribe(self):
        def ejecutar(*args):
            salida = self.compose(*args)
            if args[0] == 'cp': self.destino.write_bytes(b'ajeno')
            return salida
        self.c.compose.side_effect = ejecutar
        with self.assertRaises(FileExistsError): self.c.descargar('/hdfs/origen', self.destino)
        self.assertEqual(self.destino.read_bytes(), b'ajeno')
        self.remoto()

    def test_descarga_directorio_rechazado_sin_temporal(self):
        self.c.hdfs.side_effect = RuntimeError('El origen no es archivo regular')
        with self.assertRaisesRegex(RuntimeError, 'no es archivo regular'):
            self.c.descargar('/hdfs/directorio', self.destino)
        self.c.hdfs.assert_called_once_with('dfs', '-test', '-f', '/hdfs/directorio')
        self.c.compose.assert_not_called()
        self.assertFalse(self.destino.exists())

    def test_backend_local_conserva_comandos(self):
        self.c.backend = 'local'
        self.c.subir(self.origen, '/hdfs/nuevo')
        self.c.descargar('/hdfs/origen', self.destino)
        self.c.compose.assert_not_called()
        self.assertEqual(self.c.hdfs.call_count, 2)


if __name__ == '__main__': unittest.main()
