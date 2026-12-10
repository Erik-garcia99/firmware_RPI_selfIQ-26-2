"""Pruebas del generador sin tocar el firewall ni /etc del equipo."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / 'tools' / 'setup_firewall.sh'


class FirewallTests(unittest.TestCase):
    def generate(self, config=None, ap_cidr=''):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / 'config.json'
            if config is not None:
                config_path.write_text(json.dumps(config))
            # Ejecutar el script real con rutas aisladas y comandos de sistema
            # simulados; nunca requiere root ni instala/aplica reglas.
            script = SCRIPT.read_text().replace(
                "if [[ $EUID -ne 0 ]]; then", "if false; then"
            ).replace('/etc/', f'{root}/etc/')
            executable = root / 'setup.sh'
            executable.write_text(script)
            binaries = root / 'bin'
            binaries.mkdir()
            for name in ('nft', 'systemctl'):
                stub = binaries / name
                stub.write_text('#!/bin/sh\nexit 0\n')
                stub.chmod(0o755)
            env = dict(os.environ, PATH=f'{binaries}:{os.environ["PATH"]}',
                       SELFIQ_CONFIG=str(config_path),
                       IOT_CIDR='192.168.1.0/24',
                       ADMIN_CIDR='192.168.1.0/24',
                       AP_CIDR=ap_cidr, SSH_CONNECTION='')
            result = subprocess.run(['bash', str(executable)], env=env,
                                    capture_output=True, text=True)
            rules = root / 'etc/nftables.d/selfiq.nft'
            return result, rules.read_text() if rules.exists() else ''

    def test_default_ap_allowed_without_environment(self):
        result, rules = self.generate()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ip saddr { 192.168.1.0/24, 192.168.50.0/24 } '
                      'tcp dport { 80, 5000, 8883 } accept', rules)
        self.assertIn('ip saddr 192.168.50.0/24 udp dport 53 accept', rules)
        self.assertIn('ip saddr 192.168.1.0/24 tcp dport 22 accept', rules)
        self.assertIn('policy drop;', rules)

    def test_installed_ap_address(self):
        result, rules = self.generate({'ap_ip': '192.168.77.1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('192.168.77.0/24', rules)
        self.assertNotIn('192.168.50.0/24', rules)

    def test_explicit_override(self):
        result, rules = self.generate({'ap_ip': '192.168.77.1'}, '10.42.0.0/24')
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('10.42.0.0/24', rules)
        self.assertNotIn('192.168.77.0/24', rules)

    def test_invalid_config_does_not_install_rules(self):
        result, rules = self.generate({'ap_ip': 'invalid'})
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(rules, '')

    def test_same_subnet_does_not_duplicate_sources(self):
        result, rules = self.generate({'ap_ip': '192.168.1.1'})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('ip saddr 192.168.1.0/24 tcp dport { 80, 5000, 8883 } accept', rules)
        self.assertNotIn('{ 192.168.1.0/24, 192.168.1.0/24 }', rules)
