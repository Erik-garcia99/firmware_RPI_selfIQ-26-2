import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from selfiq.mqtt_bridge import MQTTBridge
from selfiq.backend_link import BackendLink

NODE = '11111111-1111-4111-8111-111111111111'
BRANCH = '22222222-2222-4222-8222-222222222222'
COMMAND_TOPIC = f'selfiq/{BRANCH}/{NODE}/shelf_cam/command'
ACK_TOPIC = COMMAND_TOPIC + '/ack'


def ack(ok=True, req_id='req-1', profile='high', interval_s=15, ttl_s=60,
        error=None):
    body = {'type': 'cfg_ack', 'req_id': req_id, 'ok': ok}
    if ok:
        body.update(profile=profile, interval_s=interval_s, ttl_s=ttl_s)
    if error:
        body['error'] = error
    return json.dumps(body).encode()


class CfgCommandTests(unittest.TestCase):
    def setUp(self):
        self.bridge = MQTTBridge(SimpleNamespace(), SimpleNamespace(branch_id=BRANCH))
        self.bridge.connected = True
        self.bridge.subscriptions_ready.set()
        self.bridge.client = Mock()
        self.command = {
            'node_id': NODE,
            'branch_id': BRANCH,
            'module': 'shelf_cam',
            'req_id': 'req-1',
            'profile': 'high',
            'interval_s': 15,
            'ttl_s': 60,
        }

    def ack_on_publish(self, body):
        def reply(topic, payload, qos, retain):
            self.assertEqual(topic, COMMAND_TOPIC)
            self.assertEqual(qos, 1)
            self.assertFalse(retain)
            sent = json.loads(payload)
            self.assertEqual(sent['type'], 'cfg.set')
            self.assertEqual(sent['req_id'], 'req-1')
            self.assertEqual(sent['profile'], 'high')
            self.assertEqual(sent['interval_s'], 15)
            self.assertEqual(sent['ttl_s'], 60)
            self.bridge._on_message(None, None, SimpleNamespace(
                topic=ACK_TOPIC, retain=False, payload=body))
            return Mock(rc=0)
        return reply

    def test_publishes_and_waits_for_matching_ack(self):
        self.bridge.client.publish.side_effect = self.ack_on_publish(ack())
        result = self.bridge.set_cfg(dict(self.command))
        self.assertTrue(result['cfg'])
        self.assertTrue(result['ok'])
        self.assertEqual(result['profile'], 'high')
        self.assertEqual(result['interval_s'], 15)
        self.assertEqual(result['ttl_s'], 60)
        self.assertEqual(result['req_id'], 'req-1')
        self.assertFalse(self.bridge._roi_waiters)

    def test_roi_ack_also_wakes_cfg_waiter(self):
        body = json.dumps({'type': 'roi_ack', 'req_id': 'req-1', 'ok': True,
                           'profile': 'low', 'interval_s': 300,
                           'ttl_s': 60}).encode()
        self.bridge.client.publish.side_effect = self.ack_on_publish(body)
        self.assertTrue(self.bridge.set_cfg(dict(self.command))['ok'])

    def test_ack_with_other_req_id_does_not_wake_waiter(self):
        waiter = {'event': Mock(), 'req_id': 'otro', 'result': None}
        self.bridge._roi_waiters['otro'] = waiter
        self.assertFalse(self.bridge.notify_roi_ack(ack(req_id='distinto')))
        waiter['event'].set.assert_not_called()

    def test_ack_ok_false_returns_node_error(self):
        self.bridge.client.publish.side_effect = self.ack_on_publish(
            ack(ok=False, error='invalid_payload'))
        with self.assertRaisesRegex(ValueError, 'invalid_payload'):
            self.bridge.set_cfg(dict(self.command))
        self.assertFalse(self.bridge._roi_waiters)

    def test_timeout_reports_clear_error(self):
        self.bridge.client.publish.return_value = Mock(rc=0)
        with patch('selfiq.mqtt_bridge.threading.Event') as event:
            event.return_value.wait.return_value = False
            with self.assertRaisesRegex(ValueError, 'timeout'):
                self.bridge.set_cfg(dict(self.command))
        self.assertFalse(self.bridge._roi_waiters)

    def test_rejects_invalid_payload(self):
        for change in ({'module': 'guide'}, {'req_id': ''},
                       {'profile': 'racing'}, {'interval_s': 4},
                       {'interval_s': 3601}, {'interval_s': True},
                       {'ttl_s': 4}, {'ttl_s': 3601},
                       {'node_id': 'no-uuid'}, {'branch_id': 'no-uuid'}):
            with self.subTest(change=change):
                with self.assertRaises(ValueError):
                    self.bridge.set_cfg({**self.command, **change})
        self.bridge.client.publish.assert_not_called()

    def test_backend_link_allows_cfg_set(self):
        async def execute(command, message):
            self.assertEqual(command, 'cfg.set')
            self.assertEqual(message['profile'], 'normal')
            return {'cfg': True, 'ok': True, 'profile': 'normal'}

        link = BackendLink(SimpleNamespace(), execute)
        result = asyncio.run(link.process(json.dumps({
            'type': 'command', 'id': 'cfg-1', 'command': 'cfg.set',
            'node_id': NODE, 'branch_id': BRANCH, 'profile': 'normal',
            'interval_s': 120, 'ttl_s': 60})))
        self.assertTrue(result['ok'])
        self.assertTrue(result['data']['cfg'])


if __name__ == '__main__':
    unittest.main()
