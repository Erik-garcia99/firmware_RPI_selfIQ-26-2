"""One-shot aforo correction; success requires the ESP32's NVS-commit receipt."""
import json
import logging
import re
import threading
import time
from uuid import UUID

MODULE = 'capacity_atmosphere'
BOOT_EVENT = re.compile(r'^esp-[0-9a-f]{12}-([0-9a-f]{16})-[0-9a-f]{8}$')
log = logging.getLogger('selfiq.aforo')


class AforoControl:
    def __init__(self, bridge):
        self.bridge = bridge
        self.lock = threading.Lock()
        self.samples = {}
        self.waiters = {}

    def disconnected(self):
        with self.lock:
            self.samples.clear()
            for waiter in self.waiters.values():
                waiter['event'].set()  # unknown, never a successful result

    def receive(self, message):
        parts = message.topic.split('/')
        if (len(parts) not in (5, 6) or parts[0] != 'selfiq'
                or parts[3] != MODULE or message.retain):
            return False
        try:
            branch, node = str(UUID(parts[1])), str(UUID(parts[2]))
        except ValueError:
            return False
        if branch != self.bridge.backend.branch_id:
            return False
        key = (branch, node)
        if parts[4:] == ['telemetry'] and len(message.payload) <= 512:
            try:
                data = json.loads(message.payload)
                match = BOOT_EVENT.fullmatch(data['event_id'])
                uptime = data['uptime_ms']
                if not match or type(uptime) is not int or uptime < 0:
                    return False
                with self.lock:
                    old = self.samples.get(key)
                    if not old or old['boot'] != match[1] or uptime > old['uptime']:
                        self.samples[key] = {
                            'boot': match[1], 'uptime': uptime, 'at': time.monotonic()}
            except (ValueError, TypeError, KeyError, AttributeError):
                pass
            return False  # normal durable telemetry reception still runs
        if parts[4:] != ['command', 'ack']:
            return False
        raw = message.payload
        if len(raw) != 21 or raw[:2] != b'\x82\x01':
            return True
        req_id = str(UUID(bytes=raw[2:18]))
        with self.lock:
            waiter = self.waiters.get(key)
            if (waiter and waiter['req_id'] == req_id
                    and raw[19] == waiter['occupancy'] and raw[18] <= 4):
                waiter['result'] = {
                    'applied': raw[18] == 0, 'status': raw[18],
                    'req_id': req_id, 'node_id': node,
                    'occupancy': raw[19], 'current_occupancy': raw[20]}
                waiter['event'].set()
        return True

    def adjust(self, message):
        branch, node, req_id = (str(UUID(message[key]))
                                for key in ('branch_id', 'node_id', 'req_id'))
        occupancy = message.get('occupancy')
        if type(occupancy) is not int or not 0 <= occupancy <= 100:
            raise ValueError('Aforo inválido: usa un entero de 0 a 100')
        bridge = self.bridge
        if branch != bridge.backend.branch_id or not bridge.connected or bridge.client is None:
            raise ValueError('MQTT local no disponible para esta sucursal')
        if not bridge.subscriptions_ready.wait(2):
            raise ValueError('MQTT todavía no está listo para confirmar ajustes')
        key = (branch, node)
        waiter = {'req_id': req_id, 'occupancy': occupancy,
                  'event': threading.Event(), 'result': None}
        with self.lock:
            if key in self.waiters:
                raise ValueError('Ya hay un ajuste de aforo pendiente para este nodo')
            sample = self.samples.get(key)
            age = time.monotonic() - sample['at'] if sample else 999
            if not 0 <= age <= 60:
                raise ValueError('Sin lectura reciente del ESP32; espera su reporte de 30 s')
            self.waiters[key] = waiter
        try:
            deadline = sample['uptime'] + int(age * 1000) + 10000
            payload = (b'\x02\x01' + UUID(req_id).bytes + sample['boot'].encode('ascii')
                       + deadline.to_bytes(8, 'big') + bytes([occupancy]))
            topic = f'selfiq/{branch}/{node}/{MODULE}/command'
            # Never persist/replay adjustments as telemetry. Firmware enforces
            # boot + a short monotonic deadline, even if broker delivery is late.
            info = bridge.client.publish(topic, payload, qos=1, retain=False)
            if info.rc != 0:
                raise ValueError('No se pudo enviar el ajuste al ESP32')
            log.info('Ajuste enviado: nodo=%s req=%s personas=%s', node, req_id, occupancy)
            if not waiter['event'].wait(10) or waiter['result'] is None:
                log.warning('Ajuste sin confirmación: nodo=%s req=%s', node, req_id)
                raise ValueError('Sin confirmación del ESP32; consulta el aforo antes de repetir')
            if not waiter['result']['applied']:
                raise ValueError('El ESP32 rechazó el ajuste o no pudo guardarlo')
            log.info('Ajuste confirmado por ESP32: nodo=%s req=%s personas=%s', node, req_id, occupancy)
            return waiter['result']
        finally:
            with self.lock:
                self.waiters.pop(key, None)
