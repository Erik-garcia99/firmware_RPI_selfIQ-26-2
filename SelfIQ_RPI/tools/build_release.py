#!/usr/bin/env python3
"""Empaqueta y firma una versión del gateway SelfIQ.

Genera ``dist/selfiq-gateway-<versión>.tar.gz`` y ``dist/release.json`` firmado
con Ed25519. El gateway descarga el manifiesto con ``selfiq_update.py``.

Ejemplo::

    python3 tools/build_release.py \
        --key ~/.keys/selfiq-release.pem \
        --base-url https://descargas.ejemplo.mx/selfiq \
        --channel stable

La clave privada nunca se versiona ni se copia al gateway.
"""
import argparse
import base64
import hashlib
import json
import tarfile
from datetime import datetime, timezone
from pathlib import Path

from selfiq_update import canonical

ROOT = Path(__file__).resolve().parent.parent
PACKAGE_ITEMS = ('VERSION', 'requirements.txt', 'selfiq', 'tools',
                 'selfiq.service', 'selfiq-update.service',
                 'selfiq-update.timer')


def skipped(info):
    name = Path(info.name).name
    if name in ('__pycache__', '.venv') or name.endswith(('.pyc', '.pyo')):
        return None
    info.uid = info.gid = 0
    info.uname = info.gname = ''
    return info


def build(version, base_url, channel, min_version, notes, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    name = f'selfiq-gateway-{version}.tar.gz'
    archive_path = output / name
    with tarfile.open(archive_path, 'w:gz') as archive:
        for item in PACKAGE_ITEMS:
            path = ROOT / item
            if not path.exists():
                raise SystemExit(f'Falta {path}')
            archive.add(path, arcname=item, filter=skipped)
    digest = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    manifest = {
        'version': version,
        'channel': channel,
        'url': f'{base_url.rstrip("/")}/{name}',
        'sha256': digest,
        'min_version': min_version,
        'published_at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
        'notes': notes,
    }
    return manifest


def sign(manifest, key_path):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = serialization.load_pem_private_key(Path(key_path).read_bytes(), password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise SystemExit('La clave privada debe ser Ed25519')
    manifest['signature'] = base64.b64encode(key.sign(canonical(manifest))).decode()
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description='Empaqueta y firma el gateway.')
    parser.add_argument('--version', default=(ROOT / 'VERSION').read_text().strip())
    parser.add_argument('--key', required=True, help='clave privada Ed25519 (PEM)')
    parser.add_argument('--base-url', required=True, help='URL donde se publicarán los archivos')
    parser.add_argument('--channel', default='stable')
    parser.add_argument('--min-version', default='')
    parser.add_argument('--notes', default='')
    parser.add_argument('--output', default=str(ROOT / 'dist'))
    args = parser.parse_args(argv)

    manifest = build(args.version, args.base_url, args.channel,
                     args.min_version, args.notes, args.output)
    manifest = sign(manifest, args.key)
    target = Path(args.output) / 'release.json'
    target.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + '\n',
                      encoding='utf-8')
    print(f'Paquete y manifiesto en {args.output}')
    print(f'Versión {manifest["version"]} · sha256 {manifest["sha256"]}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
