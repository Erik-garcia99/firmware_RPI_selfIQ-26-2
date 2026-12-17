#!/usr/bin/env python3
"""Actualización automática firmada del gateway SelfIQ.

Descarga un manifiesto ``release.json`` por HTTPS, verifica su firma Ed25519,
compara la versión con la instalada y, si hay una nueva, descarga el paquete,
verifica su sha256, lo instala en /opt/selfiq y reinicia el servicio. Si el
servicio no queda sano, restaura la versión anterior (rollback).

Nunca modifica /etc/selfiq (configuración y credenciales) ni /var/lib/selfiq
(cola, base y estado).

Configuración en /etc/selfiq/update.env (modo 600)::

    SELFIQ_UPDATE_ENABLED=1
    SELFIQ_UPDATE_URL=https://descargas.ejemplo.mx/selfiq/release.json
    SELFIQ_UPDATE_CHANNEL=stable
    SELFIQ_UPDATE_PUBKEY=/etc/selfiq/update_pubkey.pem
    SELFIQ_UPDATE_HEALTH_TIMEOUT=90
"""
import argparse
import base64
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

APP_DIR = Path('/opt/selfiq')
ETC_DIR = Path('/etc/selfiq')
STATE_DIR = Path('/var/lib/selfiq')
UNIT_DIR = Path('/etc/systemd/system')
SERVICE = 'selfiq.service'
MAX_MANIFEST = 64 * 1024
MAX_ARTIFACT = 128 * 1024 * 1024
HEALTH_URL = 'http://127.0.0.1/'
CODE_ENTRIES = ('selfiq', 'tools')
FILE_ENTRIES = ('VERSION', 'requirements.txt')
UNIT_FILES = ('selfiq.service',)


def log(message):
    print(message, flush=True)


def parse_version(value):
    numbers = tuple(int(part) for part in re.findall(r'\d+', str(value)))
    return numbers or (0,)


def is_newer(candidate, current):
    a, b = parse_version(candidate), parse_version(current)
    size = max(len(a), len(b))
    return a + (0,) * (size - len(a)) > b + (0,) * (size - len(b))


def canonical(payload):
    """JSON canónico: el empaquetador y el actualizador deben coincidir."""
    return json.dumps(payload, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False).encode('utf-8')


def verify_manifest(manifest, public_key_path):
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    if not isinstance(manifest, dict):
        raise ValueError('El manifiesto no es un objeto JSON')
    signature = manifest.get('signature')
    if not isinstance(signature, str) or not signature:
        raise ValueError('El manifiesto no está firmado')
    payload = {key: value for key, value in manifest.items() if key != 'signature'}
    key = serialization.load_pem_public_key(Path(public_key_path).read_bytes())
    if not isinstance(key, Ed25519PublicKey):
        raise ValueError('La clave pública de actualización no es Ed25519')
    try:
        key.verify(base64.b64decode(signature), canonical(payload))
    except (InvalidSignature, ValueError) as exc:
        raise ValueError('La firma del manifiesto no es válida') from exc
    return payload


def read_env(path):
    values = {}
    path = Path(path)
    if not path.exists():
        return values
    for line in path.read_text(encoding='utf-8').splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, _, value = line.partition('=')
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def fetch(url, limit):
    request = urllib.request.Request(url, headers={'User-Agent': 'SelfIQ-updater'})
    with urllib.request.urlopen(request, timeout=30) as response:
        declared = response.headers.get('Content-Length')
        if declared is not None and int(declared) > limit:
            raise ValueError('La respuesta excede el tamaño permitido')
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError('La respuesta excede el tamaño permitido')
    return data


def safe_extract(archive, destination):
    destination = Path(destination).resolve()
    for member in archive.getmembers():
        target = (destination / member.name).resolve()
        if target != destination and destination not in target.parents:
            raise ValueError(f'Ruta fuera del destino: {member.name}')
        if member.issym() or member.islnk():
            raise ValueError(f'Enlace no permitido: {member.name}')
        if not (member.isfile() or member.isdir()):
            raise ValueError(f'Tipo de entrada no permitido: {member.name}')
    archive.extractall(destination)


def validate_package(root):
    root = Path(root)
    for required in ('selfiq/app.py', 'VERSION', 'requirements.txt'):
        if not (root / required).is_file():
            raise ValueError(f'El paquete no contiene {required}')
    return root


def installed_version():
    path = APP_DIR / 'VERSION'
    return path.read_text(encoding='utf-8').strip() if path.exists() else '0'


def run(command, **kwargs):
    kwargs.setdefault('timeout', 300)
    return subprocess.run(command, check=True, **kwargs)


def service_healthy(timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        active = subprocess.run(['systemctl', 'is-active', '--quiet', SERVICE],
                                check=False).returncode == 0
        if active:
            try:
                urllib.request.urlopen(HEALTH_URL, timeout=3)
                return True
            except urllib.error.HTTPError:
                # Responde (403/404 incluidos): el proceso está sirviendo.
                return True
            except Exception:
                pass
        time.sleep(2)
    return False


def backup_current(backup):
    backup = Path(backup)
    backup.mkdir(parents=True, exist_ok=True)
    for name in CODE_ENTRIES:
        source = APP_DIR / name
        if source.exists():
            shutil.copytree(source, backup / name)
    for name in FILE_ENTRIES:
        source = APP_DIR / name
        if source.exists():
            shutil.copy2(source, backup / name)
    for name in UNIT_FILES:
        source = UNIT_DIR / name
        if source.exists():
            shutil.copy2(source, backup / name)


def restore_current(backup):
    backup = Path(backup)
    for name in CODE_ENTRIES:
        source, target = backup / name, APP_DIR / name
        if source.exists():
            if target.exists():
                shutil.rmtree(target)
            shutil.copytree(source, target)
    for name in FILE_ENTRIES:
        if (backup / name).exists():
            shutil.copy2(backup / name, APP_DIR / name)
    for name in UNIT_FILES:
        if (backup / name).exists():
            shutil.copy2(backup / name, UNIT_DIR / name)


def install_package(package):
    package = Path(package)
    for name in CODE_ENTRIES:
        source, target = package / name, APP_DIR / name
        if not source.exists():
            continue
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(source, target)
    for name in FILE_ENTRIES:
        if (package / name).exists():
            shutil.copy2(package / name, APP_DIR / name)
    unit_changed = False
    for name in UNIT_FILES:
        source = package / name
        if source.exists():
            target = UNIT_DIR / name
            if not target.exists() or target.read_bytes() != source.read_bytes():
                shutil.copy2(source, target)
                unit_changed = True
    return unit_changed


def install_dependencies(old_requirements, new_requirements):
    if old_requirements != new_requirements:
        log('Dependencias cambiaron; instalando requirements.txt')
        run([sys.executable, '-m', 'pip', 'install', '--no-input', '-q',
             '-r', str(APP_DIR / 'requirements.txt')], timeout=900)
    probe = subprocess.run([sys.executable, '-c', 'import paho.mqtt.client'],
                           check=False)
    if probe.returncode != 0:
        run([sys.executable, '-m', 'pip', 'install', '--no-input', '-q',
             'paho-mqtt>=2,<3'], timeout=300)


def update(settings, force=False, dry_run=False):
    url = settings.get('SELFIQ_UPDATE_URL', '').strip()
    if not url:
        log('Sin SELFIQ_UPDATE_URL; no hay origen de actualizaciones.')
        return 0
    manifest = json.loads(fetch(url, MAX_MANIFEST))
    public_key = settings.get('SELFIQ_UPDATE_PUBKEY',
                              str(ETC_DIR / 'update_pubkey.pem'))
    payload = verify_manifest(manifest, public_key)

    channel = settings.get('SELFIQ_UPDATE_CHANNEL', '')
    if channel and payload.get('channel') and payload['channel'] != channel:
        log(f'El manifiesto es del canal {payload["channel"]}; se espera {channel}.')
        return 0

    current = installed_version()
    remote = str(payload.get('version', '')).strip()
    if not remote:
        raise ValueError('El manifiesto no declara versión')
    if not force and not is_newer(remote, current):
        log(f'Gateway al día: {current} (remoto {remote}).')
        return 0
    minimum = str(payload.get('min_version', '')).strip()
    if minimum and parse_version(current) < parse_version(minimum):
        log(f'Se requiere al menos {minimum} y está {current}; '
            'actualice manualmente con update_registration.sh.')
        return 1

    artifact_url = urllib.parse.urljoin(url, str(payload.get('url', '')))
    expected = str(payload.get('sha256', '')).lower()
    if not artifact_url or len(expected) != 64:
        raise ValueError('El manifiesto no declara url/sha256 válidos')

    STATE_DIR.mkdir(parents=True, exist_ok=True)
    workdir = Path(tempfile.mkdtemp(prefix='selfiq-update-', dir=STATE_DIR))
    try:
        log(f'Descargando {remote} desde {artifact_url}')
        data = fetch(artifact_url, MAX_ARTIFACT)
        digest = hashlib.sha256(data).hexdigest()
        if digest != expected:
            raise ValueError('El sha256 del paquete no coincide con el manifiesto')
        archive_path = workdir / 'package.tar.gz'
        archive_path.write_bytes(data)
        package = workdir / 'package'
        package.mkdir()
        with tarfile.open(archive_path, 'r:gz') as archive:
            safe_extract(archive, package)
        validate_package(package)
        if dry_run:
            log(f'Paquete {remote} válido; no se instala (dry-run).')
            return 0

        backup = workdir / 'backup'
        backup_current(backup)
        old_requirements = (APP_DIR / 'requirements.txt').read_bytes() \
            if (APP_DIR / 'requirements.txt').exists() else b''
        try:
            unit_changed = install_package(package)
            install_dependencies(old_requirements,
                                 (APP_DIR / 'requirements.txt').read_bytes())
            if unit_changed:
                run(['systemctl', 'daemon-reload'])
            run(['systemctl', 'restart', SERVICE])
            timeout = int(settings.get('SELFIQ_UPDATE_HEALTH_TIMEOUT', '90'))
            if not service_healthy(timeout):
                raise RuntimeError('El servicio no respondió después de la actualización')
        except Exception:
            log('Actualización fallida; restaurando la versión anterior.')
            restore_current(backup)
            subprocess.run(['systemctl', 'daemon-reload'], check=False)
            subprocess.run(['systemctl', 'restart', SERVICE], check=False)
            raise
        log(f'Gateway actualizado a {remote}.')
        return 0
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description='Actualiza el gateway SelfIQ.')
    parser.add_argument('--env', default=str(ETC_DIR / 'update.env'))
    parser.add_argument('--check', action='store_true')
    parser.add_argument('--force', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)

    settings = read_env(args.env)
    if settings.get('SELFIQ_UPDATE_ENABLED', '1') in ('0', 'false', 'False'):
        log('Actualización automática deshabilitada.')
        return 0

    lock_path = STATE_DIR / 'update.lock'
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    with open(lock_path, 'w') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log('Ya hay otra actualización en curso.')
            return 0
        return update(settings, force=args.force, dry_run=args.dry_run or args.check)


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except Exception as exc:
        log(f'Actualización abortada: {exc}')
        raise SystemExit(1)
