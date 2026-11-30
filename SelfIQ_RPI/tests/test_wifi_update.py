"""Credential recovery is independent from enrollment and keeps verified STA."""
import asyncio
import json
from pathlib import Path
import unittest

import httpx

from selfiq.app import create_app
from selfiq.controller import Controller, WIFI_UPDATE_SECONDS
from selfiq.credential_integrity import read_state
from selfiq.models import Credentials
from selfiq.protocol import HEADER, encode, read_frame, credentials_frame
from test_selfiq import FakeNetwork
from test_support import make_config


class WifiUpdateTests(unittest.TestCase):
    def setUp(self):
        self.config = make_config()
        self.net = FakeNetwork()
        self.now = 1000
        self.ctrl = Controller(self.config, self.net, clock=lambda: self.now)
        self.old = Credentials('old-network', 'old-password')
        self.new = Credentials('new-network', 'new-password')
        self.ctrl.configure(self.old)

    def change_network(self, creds=None):
        self.net.current = None
        self.ctrl.configure(creds or self.new)

    def test_replacement_opens_update_not_discovery_and_delivers_new_credentials(self):
        self.change_network()
        self.assertTrue(self.net.ap_active)
        self.assertTrue(self.ctrl.online)
        self.assertEqual(self.ctrl.pairing_until, 0)
        self.assertEqual(self.ctrl.requested_credentials(), self.new)
        self.assertEqual(read_state(self.config.state_file)['credentials']['ssid'], self.new.ssid)

    def test_password_change_with_same_ssid_also_opens_update(self):
        changed = Credentials(self.old.ssid, 'changed-password')
        self.change_network(changed)
        self.assertEqual(self.ctrl.requested_credentials(), changed)

    def test_first_setup_does_not_open_update_or_enrollment(self):
        self.assertFalse(self.net.ap_active)
        self.assertFalse(self.ctrl.can_distribute())
        self.assertEqual(self.ctrl.wifi_update_until, 0)
        self.assertEqual(self.ctrl.pairing_until, 0)

    def test_manual_update_reuses_file_and_active_profile_without_new_credentials(self):
        saved = Path(self.config.state_file).read_bytes()
        profile = self.net.current
        self.ctrl.reopen_wifi_update()
        self.assertEqual(self.ctrl.requested_credentials(), self.old)
        self.assertEqual(Path(self.config.state_file).read_bytes(), saved)
        self.assertEqual(self.net.current, profile)
        self.assertEqual(self.ctrl.pairing_until, 0)

    def test_update_survives_idle_and_discovery_close_but_has_fixed_deadline(self):
        self.change_network()
        deadline = self.ctrl.wifi_update_until
        self.ctrl.reopen()
        self.ctrl.stop_provisioning()
        self.assertEqual(self.ctrl.pairing_until, 0)
        self.assertTrue(self.net.ap_active)
        self.now += self.config.idle_seconds + 1
        self.ctrl.tick()
        self.assertEqual(self.ctrl.requested_credentials(), self.new)
        self.assertEqual(self.ctrl.wifi_update_until, deadline)
        self.now = deadline
        self.assertIsNone(self.ctrl.requested_credentials())
        self.ctrl.tick()
        self.assertFalse(self.net.ap_active)
        self.assertTrue(self.ctrl.online)
        self.assertEqual(self.ctrl.wifi_update_until, 0)

    def test_other_active_profile_cannot_receive_stale_credentials(self):
        self.net.current = 'external-network'
        with self.assertRaises(ValueError):
            self.ctrl.reopen_wifi_update()
        self.net.current = self.ctrl.profile
        self.ctrl.reopen_wifi_update()
        self.net.current = 'external-network'
        self.assertIsNone(self.ctrl.requested_credentials())

    def test_ap_failure_keeps_new_verified_sta_and_retries_ap_on_tick(self):
        self.net.ap_fails = True
        with self.assertLogs('selfiq', level='ERROR'):
            self.change_network()
        self.assertTrue(self.ctrl.online)
        self.assertTrue(self.net.active(self.ctrl.profile))
        self.assertEqual(read_state(self.config.state_file)['credentials']['ssid'], self.new.ssid)
        self.assertFalse(self.ctrl.can_distribute())
        self.net.ap_fails = False
        self.ctrl.tick()
        self.assertEqual(self.ctrl.requested_credentials(), self.new)

    def test_failed_network_trial_does_not_replace_password_or_open_update(self):
        saved = Path(self.config.state_file).read_bytes()
        self.net.accept = False
        with self.assertLogs('selfiq', level='ERROR'), self.assertRaises(RuntimeError):
            self.change_network()
        self.assertEqual(Path(self.config.state_file).read_bytes(), saved)
        self.assertEqual(self.ctrl.creds, self.old)
        self.assertEqual(self.ctrl.wifi_update_until, 0)


class WifiUpdateTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_command_and_local_tcp_deliver_saved_credentials_without_cloud_leak(self):
        config = make_config(ap_ip='127.0.0.1', tcp_port=0)
        net = FakeNetwork()
        app = create_app(config, net)
        ctrl, tcp = app.state.controller, app.state.tcp
        creds = Credentials('test-network', 'test-password')
        ctrl.configure(creds)
        saved = Path(config.state_file).read_bytes()
        message = json.dumps({'type': 'command', 'id': 'wifi-1', 'command': 'wifi.update'})
        try:
            response = await app.state.backend.process(message)
            self.assertTrue(response['ok'])
            self.assertTrue(response['data']['wifi_update_active'])
            self.assertTrue(response['data']['tcp_activo'])
            self.assertNotIn(creds.ssid, json.dumps(response))
            self.assertNotIn(creds.password, json.dumps(response))
            self.assertEqual(ctrl.pairing_until, 0)
            deadline = ctrl.wifi_update_until
            self.assertEqual(await app.state.backend.process(message), response)
            self.assertEqual(ctrl.wifi_update_until, deadline)
            # Ending an unrelated discovery must not stop this listener.
            await app.state.execute_command('tcp.disable')
            self.assertIsNotNone(tcp.server)
            reader, writer = await asyncio.open_connection(
                '127.0.0.1', tcp.server.sockets[0].getsockname()[1])
            try:
                writer.write(encode(HEADER, 4, 1, b''))
                await writer.drain()
                status = await read_frame(reader)
                self.assertEqual(status.data[-1], 2)  # try saved STA
                writer.write(encode(HEADER, 1, 1, b''))
                await writer.drain()
                self.assertEqual((await read_frame(reader)).data, credentials_frame(creds)[4:])
            finally:
                writer.close()
                await writer.wait_closed()
            self.assertEqual(Path(config.state_file).read_bytes(), saved)
            self.assertEqual(net.current, ctrl.profile)
        finally:
            await tcp.close()

    async def test_local_update_requires_admin_and_uses_saved_credentials(self):
        config = make_config(ap_ip='127.0.0.1', tcp_port=0)
        app = create_app(config, FakeNetwork())
        ctrl = app.state.controller
        ctrl.configure(Credentials('test-network', 'test-password'))
        try:
            async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1') as client:
                self.assertEqual((await client.post('/admin/wifi/update')).status_code, 403)
                response = await client.post('/admin/wifi/update',
                                             headers={'X-SelfIQ-Token': config.admin_token})
                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.json()['wifi_update_active'])
        finally:
            await app.state.tcp.close()
