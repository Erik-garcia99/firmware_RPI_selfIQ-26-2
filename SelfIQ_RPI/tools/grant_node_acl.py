#!/usr/bin/env python3
"""Concede la ACL MQTT permanente a un nodo ya registrado.

Uso:
  sudo /opt/selfiq/.venv/bin/python tools/grant_node_acl.py MAC NODE_ID BRANCH_ID
Ejemplo:
  sudo /opt/selfiq/.venv/bin/python tools/grant_node_acl.py \
    7C:0C:5F:78:25:30 65739dac-c905-4be9-8315-fdf49079371f \
    d07018c7-99c1-490f-95b9-dd54589cf60b
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from selfiq.mqtt_auth import MqttAuth  # noqa: E402


def main():
    if len(sys.argv) != 4:
        print(__doc__)
        return 1
    MqttAuth().grant_node(sys.argv[1], sys.argv[2], sys.argv[3])
    print('ACL ampliada para', sys.argv[1])
    return 0


if __name__ == '__main__':
    sys.exit(main())
