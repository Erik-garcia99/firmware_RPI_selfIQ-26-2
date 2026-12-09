"""Aprovisionamiento de credenciales MQTT por nodo (Fase 2 de seguridad)."""
import tempfile
import unittest
import zlib
from pathlib import Path

from selfiq.mqtt_auth import MqttAuth, node_username, valid_mac
from selfiq.mqtt_bridge import mqtt_endpoint
from selfiq.protocol import mqtt_credential_frames, mqtt_credentials_blob

MAC = 'AA:BB:CC:DD:EE:01'
NODE = '11111111-2222-3333-4444-555555555555'
BRANCH = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'


def decode_blob(blob):
    body, crc = blob[:-4], int.from_bytes(blob[-4:], 'big')
    assert zlib.crc32(body) == crc
    version, port = body[0], int.from_bytes(body[1:3], 'big')
    epoch = int.from_bytes(body[3:11], 'big')
    pos = 11
    user_len = body[pos]; pos += 1
    user = body[pos:pos + user_len].decode(); pos += user_len
    pass_len = body[pos]; pos += 1
    password = body[pos:pos + pass_len].decode(); pos += pass_len
    ca_len = int.from_bytes(body[pos:pos + 2], 'big'); pos += 2
    ca = body[pos:pos + ca_len].decode()
    assert pos + ca_len == len(body)
    return version, port, epoch, user, password, ca


class MqttEndpointTest(unittest.TestCase):
    def test_defaults_without_environment(self):
        self.assertEqual(mqtt_endpoint({}), ('127.0.0.1', 8883, '', '', ''))

    def test_reads_credentials_from_environment(self):
        env = {'SELFIQ_MQTT_HOST': '127.0.0.1', 'SELFIQ_MQTT_PORT': '8884',
               'SELFIQ_MQTT_USER': 'gw-rpi-test', 'SELFIQ_MQTT_PASSWORD': 'secreto',
               'SELFIQ_MQTT_CA': '/etc/mosquitto/certs/ca.crt'}
        self.assertEqual(mqtt_endpoint(env),
                         ('127.0.0.1', 8884, 'gw-rpi-test', 'secreto',
                          '/etc/mosquitto/certs/ca.crt'))

    def test_invalid_port_falls_back_to_8883(self):
        for value in ('no-numero', '0', '70000', ''):
            self.assertEqual(mqtt_endpoint({'SELFIQ_MQTT_PORT': value})[1], 8883)


class BlobTest(unittest.TestCase):
    def test_roundtrip_and_frames(self):
        ca = '-----BEGIN CERTIFICATE-----\n' + 'A' * 1200 + '\n-----END CERTIFICATE-----\n'
        blob = mqtt_credentials_blob('node-aabbccddee01', 'secreto' * 5, 8883, ca, 1765000000)
        version, port, epoch, user, password, got_ca = decode_blob(blob)
        self.assertEqual((version, port, epoch), (1, 8883, 1765000000))
        self.assertEqual(user, 'node-aabbccddee01')
        self.assertEqual(password, 'secreto' * 5)
        self.assertEqual(got_ca, ca)

        frames = list(mqtt_credential_frames(blob))
        self.assertGreater(len(frames), 1)
        assembled = b''
        for seq, frame in enumerate(frames):
            # 54 33 | len | 2<<4|2 | seq | total | trozo
            self.assertEqual(frame[:2], b'\x54\x33')
            self.assertEqual(frame[3], 0x22)
            self.assertEqual(frame[4], seq)
            self.assertEqual(frame[5], len(frames))
            self.assertLessEqual(frame[2], 101)
            assembled += frame[6:]
        self.assertEqual(assembled, blob)

    def test_rejects_oversized_ca(self):
        with self.assertRaises(ValueError):
            mqtt_credentials_blob('u', 'p', 8883, 'A' * 2049, 0)


class AclTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        (self.root / 'certs').mkdir()
        (self.root / 'certs' / 'ca.crt').write_text('-----BEGIN CERTIFICATE-----\nX\n-----END CERTIFICATE-----\n')
        (self.root / 'selfiq.acl').write_text('user gw-rpi-test\ntopic readwrite selfiq/#\n')
        self.auth = MqttAuth(cert_dir=self.root / 'certs',
                             passwd_file=self.root / 'selfiq.passwd',
                             acl_file=self.root / 'selfiq.acl',
                             state_file=self.root / 'mqtt_nodes.json',
                             reload_command=['true'])
        self.saved = []
        self.auth._update_passwd = lambda updates, removals=(): self.saved.append(updates)

    def test_username_and_mac(self):
        self.assertTrue(valid_mac(MAC))
        self.assertEqual(node_username(MAC), 'node-aabbccddee01')
        self.assertFalse(valid_mac('AA:BB'))

    def test_credentials_creates_bootstrap_acl(self):
        blob = self.auth.credentials(MAC)
        _, port, _, user, _, _ = decode_blob(blob)
        self.assertEqual((port, user), (8883, 'node-aabbccddee01'))
        self.assertIn('node-aabbccddee01', self.saved[0])
        acl = (self.root / 'selfiq.acl').read_text()
        self.assertIn('user node-aabbccddee01', acl)
        self.assertIn('topic write selfiq/esp32_setup', acl)
        self.assertIn('topic read selfiq/esp32_setup/response/esp-aabbccddee01', acl)
        self.assertIn('user gw-rpi-test', acl)

    def test_grant_and_revoke(self):
        self.auth.credentials(MAC)
        self.auth.grant_node(MAC, NODE, BRANCH)
        acl = (self.root / 'selfiq.acl').read_text()
        self.assertIn(f'topic read selfiq/{BRANCH}/{NODE}/+/command', acl)
        self.assertIn(f'topic write selfiq/{BRANCH}/{NODE}/+/telemetry', acl)
        self.auth.revoke_node(NODE)
        acl = (self.root / 'selfiq.acl').read_text()
        self.assertNotIn(NODE, acl)
        self.assertIn('topic write selfiq/esp32_setup', acl)

    def test_grant_rejects_invalid_identity(self):
        self.auth.credentials(MAC)
        with self.assertRaises(ValueError):
            self.auth.grant_node(MAC, 'no-uuid', BRANCH)


if __name__ == '__main__':
    unittest.main()
