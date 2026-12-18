import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID

from selfiq.aforo_control import AforoControl

BRANCH = '11111111-1111-4111-8111-111111111111'
NODE = '22222222-2222-4222-8222-222222222222'
REQ = '33333333-3333-4333-8333-333333333333'
BASE = f'selfiq/{BRANCH}/{NODE}/capacity_atmosphere'


class AforoTests(unittest.TestCase):
    def setUp(self):
        ready = Mock()
        ready.wait.return_value = True
        self.bridge = SimpleNamespace(
            backend=SimpleNamespace(branch_id=BRANCH), connected=True,
            subscriptions_ready=ready, client=Mock())
        self.control = AforoControl(self.bridge)
        sample = {'event_id': 'esp-e072a16ccf9c-0123456789abcdef-00000001', 'uptime_ms': 50000}
        self.control.receive(SimpleNamespace(
            topic=BASE + '/telemetry', payload=json.dumps(sample).encode(), retain=False))
        self.message = {'branch_id': BRANCH, 'node_id': NODE, 'req_id': REQ, 'occupancy': 1}

    def ack(self, *, req=REQ, status=0, value=1, retain=False, base=BASE):
        return self.control.receive(SimpleNamespace(
            topic=base + '/command/ack', retain=retain,
            payload=b'\x82\x01' + UUID(req).bytes + bytes([status, value, value])))

    def test_publishes_nonretained_boot_bound_expiring_command_and_requires_node_ack(self):
        def publish(topic, payload, **kwargs):
            self.assertEqual(topic, BASE + '/command')
            self.assertEqual(kwargs, {'qos': 1, 'retain': False})
            self.assertEqual(len(payload), 43)
            self.assertEqual(payload[18:34], b'0123456789abcdef')
            deadline = int.from_bytes(payload[34:42], 'big')
            self.assertTrue(60000 <= deadline < 61000)
            self.ack()
            return SimpleNamespace(rc=0)
        self.bridge.client.publish.side_effect = publish
        result = self.control.adjust(self.message)
        self.assertTrue(result['applied'])
        self.assertEqual(result['occupancy'], 1)
        self.assertFalse(self.control.waiters)

    def test_wrong_identity_request_retained_or_malformed_ack_cannot_confirm(self):
        waiter = {'req_id': REQ, 'occupancy': 1, 'event': Mock(), 'result': None}
        self.control.waiters[(BRANCH, NODE)] = waiter
        self.ack(retain=True)
        self.ack(req=NODE)
        self.ack(value=2)
        self.ack(base=BASE.replace(NODE, REQ))
        self.control.receive(SimpleNamespace(
            topic=BASE + '/command/ack', payload=b'bad', retain=False))
        self.assertIsNone(waiter['result'])
        waiter['event'].set.assert_not_called()
        self.ack()
        self.assertTrue(waiter['result']['applied'])

    def test_no_receipt_is_unknown_not_broker_success_and_never_republished(self):
        self.bridge.client.publish.return_value = SimpleNamespace(rc=0)
        event = Mock()
        event.wait.return_value = False
        with patch('selfiq.aforo_control.threading.Event', return_value=event):
            with self.assertRaisesRegex(ValueError, 'Sin confirmación'):
                self.control.adjust(self.message)
        self.bridge.client.publish.assert_called_once()
        self.assertFalse(self.control.waiters)

    def test_invalid_stale_disconnected_or_concurrent_commands_are_rejected(self):
        for value in (True, -1, 101, 1.5, '1'):
            with self.assertRaises(ValueError):
                self.control.adjust({**self.message, 'occupancy': value})
        self.control.samples[(BRANCH, NODE)]['at'] = time.monotonic() - 61
        with self.assertRaisesRegex(ValueError, 'Sin lectura reciente'):
            self.control.adjust(self.message)
        self.control.samples[(BRANCH, NODE)]['at'] = time.monotonic()
        self.control.waiters[(BRANCH, NODE)] = {'event': Mock()}
        with self.assertRaisesRegex(ValueError, 'Ya hay un ajuste'):
            self.control.adjust(self.message)
        self.control.waiters.clear()
        self.control.disconnected()
        self.assertFalse(self.control.samples)
        self.bridge.connected = False
        with self.assertRaisesRegex(ValueError, 'MQTT local'):
            self.control.adjust(self.message)
        self.bridge.client.publish.assert_not_called()

    def test_rejected_nvs_commit_is_not_success(self):
        def publish(*args, **kwargs):
            self.ack(status=4)
            return SimpleNamespace(rc=0)
        self.bridge.client.publish.side_effect = publish
        with self.assertRaisesRegex(ValueError, 'no pudo guardarlo'):
            self.control.adjust(self.message)
