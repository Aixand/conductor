import importlib.util
from pathlib import Path
import unittest
from unittest.mock import Mock

script = Path(__file__).resolve().parents[3] / 'scripts/checks/crate-release.py'
spec = importlib.util.spec_from_file_location('crate_release', script)
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


def package(name, version='0.1.0-alpha.3'):
    return dict(name=name, version=version, repository='https://github.com/Aixand/conductor')


class PreflightTests(unittest.TestCase):
    def test_every_ir_version_matches_before_registry_checks(self):
        lookup = Mock()
        with self.assertRaisesRegex(ValueError, 'Tag disagrees'):
            release.check('ir/v0.1.0-alpha.3',
                          [package('aixand-ir'), package('aixand-ir-cli', '0.1.0-alpha.1')], [], lookup)
        lookup.assert_not_called()

    def test_existing_version_stops_a_partial_release(self):
        with self.assertRaisesRegex(ValueError, 'Already published'):
            release.check('ir/v0.1.0-alpha.3', [package('aixand-ir'), package('aixand-ir-cli')],
                          [], Mock(side_effect=[None, {'yanked': False}]))

    def test_runner_needs_available_ir_packages(self):
        for state in [None, {'yanked': True}]:
            with self.subTest(state=state), self.assertRaisesRegex(ValueError, 'before Runner'):
                release.check('runner/v0.1.0-alpha.3', [package('aixand-job-runner')],
                              [package('aixand-sentinel-client')], Mock(side_effect=[None, state]))
        release.check('runner/v0.1.0-alpha.3', [package('aixand-job-runner')],
                      [package('aixand-ir')], Mock(side_effect=[None, {'yanked': False}]))

    def test_registry_errors_stop_the_release(self):
        with self.assertRaises(TimeoutError):
            release.check('ir/v0.1.0-alpha.3', [package('aixand-ir')], [], Mock(side_effect=TimeoutError))
