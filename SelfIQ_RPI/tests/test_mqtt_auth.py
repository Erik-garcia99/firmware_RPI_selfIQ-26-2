"""Destino y credenciales del broker MQTT del gateway (Fase 1 de seguridad)."""
import unittest

from selfiq.mqtt_bridge import mqtt_endpoint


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


if __name__ == '__main__':
    unittest.main()
