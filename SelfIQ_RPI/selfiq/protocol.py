"""Wire protocol: uint16 BE header, uint8 length, type<<4|action, TLVs."""
import asyncio
from dataclasses import dataclass
import zlib

HEADER = 0xABCD
ACK = 0x5433
NACK = bytes.fromhex('54 33 FF FF 00')
SSID, PASSWORD = 0x69, 0x70
MAX_DATA = 100

# 0x21: el nodo pide sus credenciales MQTT (MAC) y la RPi responde en trozos.
MQTT_CREDENTIALS = 0x21
CREDENTIAL_VERSION = 1
CREDENTIAL_CHUNK = MAX_DATA - 2  # seq + total ocupan 2 bytes
CREDENTIAL_MAX_FRAMES = 64
CREDENTIAL_MAX_USER = 64
CREDENTIAL_MAX_PASSWORD = 96
CREDENTIAL_MAX_CA = 2048

@dataclass(frozen=True)
class Frame:
    header: int
    kind: int
    action: int
    data: bytes
    nack: bool = False

async def read_frame(reader, timeout=15):
    async def read():
        prefix = await reader.readexactly(3)
        header = int.from_bytes(prefix[:2], 'big')
        length = prefix[2]
        if header not in (HEADER, ACK):
            raise ValueError('Cabecera desconocida')
        if length == 255:
            tail = await reader.readexactly(2)
            if header != ACK or tail != b'\xff\x00':
                raise ValueError('NACK incorrecto')
            return Frame(ACK, 15, 15, b'\x00', True)
        if not 1 <= length <= MAX_DATA + 1:
            raise ValueError('LEN incorrecto')
        body = await reader.readexactly(length)
        return Frame(header, body[0] >> 4, body[0] & 15, body[1:])
    return await asyncio.wait_for(read(), timeout)

def encode(header, kind, action, data):
    if len(data) > MAX_DATA:
        raise ValueError('DATA excede capacidad')
    return header.to_bytes(2, 'big') + bytes([len(data) + 1, kind << 4 | action]) + data

def tlv(field, value):
    data = value.encode('utf-8')
    return bytes([field, len(data)]) + data

def credentials_frame(creds):
    data = tlv(SSID, creds.ssid)
    data += tlv(PASSWORD, creds.password)
    return encode(ACK, 1, 2, data)


def mqtt_credentials_blob(user, password, port, ca_pem, epoch):
    """Bloque binario versionado con CRC32 que el nodo guarda en NVS."""
    user, password, ca_pem = user.encode(), password.encode(), ca_pem.encode()
    if not (1 <= len(user) <= CREDENTIAL_MAX_USER and
            1 <= len(password) <= CREDENTIAL_MAX_PASSWORD and
            1 <= len(ca_pem) <= CREDENTIAL_MAX_CA and
            1 <= port <= 65535 and epoch >= 0):
        raise ValueError('Credenciales MQTT fuera de rango')
    body = (bytes((CREDENTIAL_VERSION, port >> 8, port & 0xff)) +
            int(epoch).to_bytes(8, 'big') +
            bytes((len(user),)) + user +
            bytes((len(password),)) + password +
            len(ca_pem).to_bytes(2, 'big') + ca_pem)
    return body + (zlib.crc32(body) & 0xffffffff).to_bytes(4, 'big')


def mqtt_credential_frames(blob):
    """Divide el bloque en frames ACK 2/2: [seq][total][trozo]."""
    total = (len(blob) + CREDENTIAL_CHUNK - 1) // CREDENTIAL_CHUNK
    if not 1 <= total <= CREDENTIAL_MAX_FRAMES:
        raise ValueError('Bloque de credenciales demasiado grande')
    for seq in range(total):
        part = blob[seq * CREDENTIAL_CHUNK:(seq + 1) * CREDENTIAL_CHUNK]
        yield encode(ACK, 2, 2, bytes((seq, total)) + part)
