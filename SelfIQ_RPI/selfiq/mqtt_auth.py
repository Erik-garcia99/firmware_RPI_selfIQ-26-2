"""Credenciales MQTT por nodo y ACL del broker, generadas por la RPi.

Un nodo recibe su usuario/contraseña por el TCP de aprovisionamiento. Mientras
no se registra solo puede hablar de su alta; al registrarse se amplía su ACL al
prefijo exacto de su nodo. Ningún secreto se escribe en logs.
"""
import grp
import json
import os
import pwd
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from .models import atomic_json

MAC_RE = re.compile(r'^(?:[0-9A-F]{2}:){5}[0-9A-F]{2}$')
UUID_RE = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
NODE_PREFIX = 'node-'


def valid_mac(value):
    return isinstance(value, str) and bool(MAC_RE.fullmatch(value.upper()))


def node_username(mac):
    if not valid_mac(mac):
        raise ValueError('MAC inválida')
    return NODE_PREFIX + mac.replace(':', '').lower()


class MqttAuth:
    def __init__(self, cert_dir='/etc/mosquitto/certs',
                 passwd_file='/etc/mosquitto/selfiq.passwd',
                 acl_file='/etc/mosquitto/selfiq.acl',
                 state_file='/var/lib/selfiq/mqtt_nodes.json',
                 port=8883, reload_command=None):
        self.cert_dir = Path(cert_dir)
        self.passwd_file = Path(passwd_file)
        self.acl_file = Path(acl_file)
        self.state_file = Path(state_file)
        self.port = int(port)
        self.reload_command = reload_command or [
            'systemctl', 'kill', '--signal=HUP', 'mosquitto.service']
        self._lock = threading.Lock()

    # --- estado y archivos -------------------------------------------------
    def _load_state(self):
        try:
            with open(self.state_file) as source:
                value = json.load(source)
            if isinstance(value, dict) and isinstance(value.get('nodes', {}), dict):
                return value
        except (OSError, ValueError):
            pass
        return {'gateway': '', 'nodes': {}}

    def _gateway_user(self, state):
        if state.get('gateway'):
            return state['gateway']
        try:
            for line in self.acl_file.read_text().splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0] == 'user' and parts[1].startswith('gw-'):
                    return parts[1]
        except OSError:
            pass
        return 'gw-local'

    @staticmethod
    def _node_topics(mac, node_id='', branch_id=''):
        client_id = 'esp-' + mac.replace(':', '').lower()
        topics = [('write', 'selfiq/esp32_setup'),
                  ('read', 'selfiq/esp32_setup/response/' + client_id)]
        if node_id and branch_id:
            base = f'selfiq/{branch_id}/{node_id}'
            topics += [
                ('write', base + '/+/telemetry'),
                ('write', base + '/+/events'),
                ('write', base + '/+/availability'),
                ('write', base + '/+/heartbeat'),
                ('write', base + '/+/status'),
                ('write', base + '/+/command/ack'),
                ('write', base + '/+/capabilities'),
                ('write', base + '/control/result'),
                ('read', base + '/+/ack'),
                ('read', base + '/+/command'),
                ('read', base + '/control/command'),
            ]
        return topics

    def _write_acl(self, state):
        lines = ['# Generado por SelfIQ; no editar a mano.',
                 'user ' + self._gateway_user(state),
                 'topic readwrite selfiq/#', '']
        for mac in sorted(state['nodes']):
            node = state['nodes'][mac]
            user = node.get('user') or node_username(mac)
            lines += [f'# Nodo {mac}', 'user ' + user]
            lines += [f'topic {access} {topic}' for access, topic in
                      self._node_topics(mac, node.get('node_id', ''),
                                        node.get('branch_id', ''))]
            lines.append('')
        data = '\n'.join(lines).encode()
        self._install(data, self.acl_file)

    def _install(self, data, target):
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(dir=target.parent)
        try:
            with os.fdopen(fd, 'wb') as output:
                output.write(data)
                output.flush()
                os.fsync(output.fileno())
            os.chmod(temporary, 0o600)
            if os.geteuid() == 0:
                try:
                    uid = pwd.getpwnam('mosquitto').pw_uid
                    gid = grp.getgrnam('mosquitto').gr_gid
                    os.chown(temporary, uid, gid)
                except KeyError:
                    pass
            os.replace(temporary, target)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def _update_passwd(self, updates, removals=()):
        work = tempfile.mkdtemp()
        try:
            temporary = Path(work) / 'passwd'
            if self.passwd_file.exists():
                temporary.write_bytes(self.passwd_file.read_bytes())
            else:
                temporary.touch()
            os.chmod(temporary, 0o600)
            for user in removals:
                subprocess.run(['mosquitto_passwd', '-D', str(temporary), user],
                               check=False, capture_output=True)
            for user, password in updates.items():
                subprocess.run(['mosquitto_passwd', '-b', str(temporary), user, password],
                               check=True, capture_output=True)
            data = temporary.read_bytes()
        finally:
            shutil.rmtree(work, ignore_errors=True)
        self._install(data, self.passwd_file)

    def _reload(self):
        try:
            subprocess.run(self.reload_command, check=False,
                           capture_output=True, timeout=10)
        except (OSError, subprocess.SubprocessError):
            pass

    # --- API ---------------------------------------------------------------
    def credentials(self, mac):
        """Crea/renueva el usuario del nodo y devuelve el bloque para el TCP."""
        from .protocol import mqtt_credentials_blob
        mac = mac.upper()
        with self._lock:
            state = self._load_state()
            user = node_username(mac)
            password = secrets.token_urlsafe(32)
            node = state['nodes'].setdefault(mac, {})
            node['user'] = user
            self._update_passwd({user: password})
            self._write_acl(state)
            atomic_json(str(self.state_file), state)
            self._reload()
            ca_pem = (self.cert_dir / 'ca.crt').read_text()
            return mqtt_credentials_blob(user, password, self.port, ca_pem,
                                         int(time.time()))

    def grant_node(self, mac, node_id, branch_id):
        """Amplía la ACL del nodo a su prefijo exacto tras registrarse."""
        mac = mac.upper()
        if not valid_mac(mac) or not UUID_RE.fullmatch(node_id or '') or not UUID_RE.fullmatch(branch_id or ''):
            raise ValueError('Identidad de nodo inválida')
        with self._lock:
            state = self._load_state()
            node = state['nodes'].setdefault(mac, {})
            node['user'] = node.get('user') or node_username(mac)
            node['node_id'], node['branch_id'] = node_id, branch_id
            self._write_acl(state)
            atomic_json(str(self.state_file), state)
            self._reload()

    def revoke_node(self, node_id):
        """Quita los permisos permanentes de una identidad dada de baja."""
        if not UUID_RE.fullmatch(node_id or ''):
            return
        with self._lock:
            state = self._load_state()
            changed = False
            for node in state['nodes'].values():
                if node.get('node_id') == node_id and node.get('branch_id'):
                    node.pop('node_id', None)
                    node.pop('branch_id', None)
                    changed = True
            if changed:
                self._write_acl(state)
                atomic_json(str(self.state_file), state)
                self._reload()
