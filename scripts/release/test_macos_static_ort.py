"""New synthetic offline-selector/recipe controls; no Cargo, network or native run."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('macos_static_ort', HERE / 'macos_static_ort.py')
mac = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mac)


class MacosStaticOrtTests(unittest.TestCase):
    def setUp(self):
        old_umask = os.umask(0o077)
        self.addCleanup(os.umask, old_umask)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.cache = self.root / 'ort-cache'
        self.lock = json.loads(mac.LOCK.read_text())
        raw = b'!<arch>\nsynthetic only, never linked\n'
        self.lock['static_library'] = {
            'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
        self.directory = self.cache / 'dfbin' / mac.TARGET / self.lock['distribution_sha256']
        self.directory.mkdir(parents=True)
        self.library = self.directory / 'libonnxruntime.a'
        self.library.write_bytes(raw)
        self.lock_path = self.root / 'macos-static-ort.lock.json'
        self.lock_path.write_text(json.dumps(self.lock))
        self.cargo_lock = self.root / 'Cargo.lock'
        self.cargo_lock.write_text('[[package]]\nname = "ort-sys"\n' + ''.join(
            f'{key} = {json.dumps(value)}\n' for key, value in self.lock['ort_sys'].items()))

    def verify(self):
        return mac.verify(self.cache, lock_path=self.lock_path, root=self.root)

    def test_exact_cached_archive_and_package_selection(self):
        original = {p: p.read_bytes() for p in (self.library, self.lock_path, self.cargo_lock)}
        with mock.patch.object(mac.subprocess, 'check_output', return_value='arm64\n') as arch:
            self.assertEqual(self.verify(), self.directory)
        arch.assert_called_once_with(
            ['/usr/bin/lipo', '-archs', str(self.library)], text=True,
            stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=5)
        self.assertEqual(original, {p: p.read_bytes() for p in original})
        # A package change must refuse before any architecture tool is considered.
        for altered in (
                self.cargo_lock.read_text().replace('2.0.0-rc.12', '2.0.0-rc.13'),
                self.cargo_lock.read_text() + self.cargo_lock.read_text()):
            self.cargo_lock.write_text(altered)
            with mock.patch.object(mac.subprocess, 'check_output') as arch:
                with self.assertRaisesRegex(ValueError, 'package differs'):
                    self.verify()
                arch.assert_not_called()
        self.cargo_lock.write_bytes(original[self.cargo_lock])

    def test_corruption_alias_architecture_and_midcheck_changes_refuse(self):
        original = self.library.read_bytes()
        self.library.write_bytes(original[:-1] + b'X')
        with mock.patch.object(mac.subprocess, 'check_output') as arch:
            with self.assertRaisesRegex(ValueError, 'checksum or size'):
                self.verify()
            arch.assert_not_called()
        self.library.write_bytes(original)
        other = self.root / 'other.a'
        other.write_bytes(original)
        self.library.unlink()
        for kind in ('symlink', 'hardlink'):
            with self.subTest(kind=kind):
                if kind == 'symlink':
                    self.library.symlink_to(other)
                else:
                    os.link(other, self.library)
                with mock.patch.object(mac.subprocess, 'check_output') as arch:
                    with self.assertRaises(ValueError):
                        self.verify()
                    arch.assert_not_called()
                self.library.unlink()
        self.library.write_bytes(original)
        with mock.patch.object(mac.subprocess, 'check_output', return_value='x86_64\n'):
            with self.assertRaisesRegex(ValueError, 'architecture differs'):
                self.verify()
        moved = self.directory.with_name(self.directory.name + '-moved')
        def alias_during_architecture(*_args, **_kwargs):
            self.directory.rename(moved)
            self.directory.symlink_to(moved, target_is_directory=True)
            return 'arm64\n'
        try:
            with mock.patch.object(mac.subprocess, 'check_output', side_effect=alias_during_architecture):
                with self.assertRaisesRegex(ValueError, 'cache directory changed'):
                    self.verify()
        finally:
            if self.directory.is_symlink():
                self.directory.unlink()
            if moved.exists():
                moved.rename(self.directory)
        def change_during_architecture(*_args, **_kwargs):
            self.library.write_bytes(original[:-1] + b'Y')
            return 'arm64\n'
        with mock.patch.object(mac.subprocess, 'check_output', side_effect=change_during_architecture):
            with self.assertRaisesRegex(ValueError, 'changed during architecture'):
                self.verify()
        # Correctly repin invalid bytes so this reaches the archive-header guard.
        invalid = b'not an archive at all\n'
        self.library.write_bytes(invalid)
        self.lock['static_library'] = {
            'sha256': hashlib.sha256(invalid).hexdigest(), 'bytes': len(invalid)}
        self.lock_path.write_text(json.dumps(self.lock))
        with mock.patch.object(mac.subprocess, 'check_output') as arch:
            with self.assertRaisesRegex(ValueError, 'not a static archive'):
                self.verify()
            arch.assert_not_called()

    def shell_fixture(self):
        checkout = self.root / 'shell-checkout'
        release = checkout / 'scripts/release'
        release.mkdir(parents=True)
        recipe = release / 'build-native'
        recipe.write_bytes((HERE / 'build-native').read_bytes())
        tools = self.root / 'fake-tools'
        tools.mkdir()
        shim = """#!PYTHON
import json, os, pathlib, sys
name = pathlib.Path(sys.argv[0]).name
log = pathlib.Path(os.environ['RECIPE_TEST_LOG'])
def record(value):
    with log.open('a') as stream:
        stream.write(json.dumps(value, sort_keys=True) + '\\n')
if name == 'rustc':
    print('host: aarch64-apple-darwin')
elif name == 'uname':
    print('Darwin')
elif name == 'nice':
    os.execv(sys.argv[3], sys.argv[3:])
elif name == 'python3':
    if len(sys.argv) > 1 and sys.argv[1] == 'scripts/release/macos_static_ort.py':
        record({'selector': sys.argv[1:]})
        if os.environ.get('RECIPE_TEST_SELECTOR_FAIL') == '1':
            sys.exit(5)
        print(os.environ['RECIPE_TEST_LIBRARY'])
elif name == 'repo-cargo':
    if sys.argv[1:] == ['--print-env']:
        print('CARGO_TARGET_DIR=' + os.environ['RECIPE_TEST_TARGET'])
        print('CARGO_HOME=' + os.environ['RECIPE_TEST_CARGO'])
    else:
        record({'build': sys.argv[1:], 'library': os.environ.get('ORT_LIB_PATH'),
                'dynamic': os.environ.get('ORT_PREFER_DYNAMIC_LINK')})
        sys.exit(37)  # Deliberate fake build stop; never enter packaging or invoke Cargo.
else:
    sys.exit(99)
""".replace('#!PYTHON', '#!' + sys.executable)
        for path in [*(tools / name for name in ('rustc', 'uname', 'nice', 'python3')),
                     checkout / 'scripts/repo-cargo']:
            path.write_text(shim)
            path.chmod(0o700)
        environment = dict(os.environ)
        for name in ('ORT_LIB_PATH', 'ORT_LIB_LOCATION', 'ORT_PREFER_DYNAMIC_LINK',
                     'ORT_IOS_XCFWK_PATH', 'ORT_IOS_XCFWK_LOCATION', 'ORT_CACHE_DIR',
                     'CARGO_NET_OFFLINE', 'RECIPE_TEST_SELECTOR_FAIL'):
            environment.pop(name, None)
        environment.update(
            PATH=str(tools) + os.pathsep + os.environ.get('PATH', '/usr/bin:/bin'),
            CARGO_BUILD_JOBS='1', TMPDIR=str(self.root),
            RECIPE_TEST_LOG=str(self.root / 'commands.jsonl'),
            RECIPE_TEST_LIBRARY=str(self.directory),
            RECIPE_TEST_TARGET=str(self.root / 'fake-target'),
            RECIPE_TEST_CARGO=str(self.root / 'fake-cargo'))
        return recipe, environment

    def invoke(self, recipe, environment):
        log = Path(environment['RECIPE_TEST_LOG'])
        if log.exists():
            log.unlink()  # Synthetic per-subcase fixture only, not an operational once.
        result = subprocess.run(
            ['/bin/bash', str(recipe), mac.TARGET, str(self.root / 'unused-dist')],
            env=environment, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            timeout=10, check=False)
        records = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return result, records

    def test_real_recipe_offline_selection_precedes_fake_build(self):
        recipe, env = self.shell_fixture()
        env.update(CARGO_NET_OFFLINE='true', ORT_CACHE_DIR=str(self.cache))
        result, records = self.invoke(recipe, env)
        self.assertEqual(result.returncode, 37, result.stderr)
        self.assertEqual(records, [
            {'selector': ['scripts/release/macos_static_ort.py', '--cache-root', str(self.cache)]},
            {'build': ['build', '--locked', '--profile', 'deploy', '-p',
                       'meerkat-recall-bin', '--features', 'rocksdb,fastembed'],
             'library': str(self.directory), 'dynamic': '0'}])
        env['RECIPE_TEST_SELECTOR_FAIL'] = '1'
        result, records = self.invoke(recipe, env)
        self.assertEqual(result.returncode, 5)
        self.assertEqual(len(records), 1)
        self.assertIn('selector', records[0])
        env.pop('RECIPE_TEST_SELECTOR_FAIL')
        env.pop('ORT_CACHE_DIR')
        result, records = self.invoke(recipe, env)
        self.assertEqual(result.returncode, 1)
        self.assertIn('requires the pinned ORT_CACHE_DIR', result.stderr)
        self.assertEqual(records, [])

    def test_real_recipe_online_and_ambient_override_boundaries(self):
        recipe, env = self.shell_fixture()
        result, records = self.invoke(recipe, env)
        self.assertEqual(result.returncode, 37, result.stderr)
        self.assertEqual(len(records), 1)
        self.assertIsNone(records[0]['library'])
        self.assertIsNone(records[0]['dynamic'])
        for setting in ('ORT_LIB_PATH', 'ORT_LIB_LOCATION', 'ORT_PREFER_DYNAMIC_LINK',
                        'ORT_IOS_XCFWK_PATH', 'ORT_IOS_XCFWK_LOCATION'):
            with self.subTest(setting=setting):
                refused = dict(env, CARGO_NET_OFFLINE='true', ORT_CACHE_DIR=str(self.cache))
                refused[setting] = 'unselected'
                result, records = self.invoke(recipe, refused)
                self.assertEqual(result.returncode, 1)
                self.assertIn('refuses ambient ' + setting, result.stderr)
                self.assertEqual(records, [])


if __name__ == '__main__':
    unittest.main()
