#!/usr/bin/env bash
set -euo pipefail
if [[ $EUID -ne 0 ]]; then echo 'Ejecute: sudo bash install.sh'; exit 1; fi
task_source_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
sta_iface="${STA_IFACE:-wlan0}"
ap_iface="${AP_IFACE:-uap0}"
virtual_ap="${VIRTUAL_AP:-true}"
wifi_country="${WIFI_COUNTRY:-MX}"
ap_ip="${AP_IP:-192.168.50.1}"
ap_ssid="${AP_SSID:-SelfIQ-Admi}"
ap_password="${AP_PASSWORD:-\$elfIQ-4dmi-1}"
tcp_port="${TCP_PORT:-5000}"
if [[ "$virtual_ap" != true && "$virtual_ap" != false ]]; then echo 'VIRTUAL_AP debe ser true o false'; exit 1; fi
if [[ "$sta_iface" == "$ap_iface" ]]; then echo 'STA y AP requieren interfaces distintas'; exit 1; fi
if [[ ! "$sta_iface" =~ ^[a-zA-Z0-9_-]{1,15}$ || ! "$ap_iface" =~ ^[a-zA-Z0-9_-]{1,15}$ || ! "$wifi_country" =~ ^[A-Z]{2}$ ]]; then echo 'Interfaz o país inválidos'; exit 1; fi
echo 'Instalando SelfIQ sin desconectar ni sobrescribir la Wi-Fi existente.'
apt-get update
apt-get install -y python3-venv network-manager iw hostapd dnsmasq iproute2 rfkill curl ca-certificates openssl avahi-daemon avahi-utils mosquitto mosquitto-clients
# Only announce the gateway hostname; TCP remains bound to the AP.
# Remove the former misleading service record if it was installed.
# MQTT broker REAL (1883), no anuncio de TCP de aprovisionamiento (5000).
install -d /etc/avahi/services
cat > /etc/avahi/services/selfiq-broker.service <<'AVAHI'
<?xml version="1.0" standalone='no'?>
<!DOCTYPE service-group SYSTEM "avahi-service.dtd">
<service-group>
  <name>selfiq-broker</name>
  <service><type>_mqtt._tcp</type><port>8883</port></service>
</service-group>
AVAHI
# Avahi host-name is independent of the system's Linux hostname.
if grep -qE '^#?host-name=' /etc/avahi/avahi-daemon.conf; then
  sed -i -E 's/^#?host-name=.*/host-name=selfiq-gateway/' /etc/avahi/avahi-daemon.conf
else
  sed -i '/^\[server\]/a host-name=selfiq-gateway' /etc/avahi/avahi-daemon.conf
fi
systemctl enable --now avahi-daemon.service
systemctl restart avahi-daemon.service
# SelfIQ launches its own isolated hostapd/dnsmasq processes; avoid double listeners.
systemctl disable hostapd.service dnsmasq.service
systemctl enable NetworkManager.service
install -d -m 755 /opt/selfiq
install -d -m 700 /etc/selfiq /var/lib/selfiq
cp -r "$task_source_dir/selfiq" /opt/selfiq/
install -d -m 755 /opt/selfiq/tools
install -m 644 "$task_source_dir/tools/configure_backend.py" /opt/selfiq/tools/configure_backend.py
install -m 644 "$task_source_dir/requirements.txt" /opt/selfiq/requirements.txt
python3 -m venv /opt/selfiq/.venv
/opt/selfiq/.venv/bin/pip install -r /opt/selfiq/requirements.txt
/opt/selfiq/.venv/bin/pip install 'paho-mqtt>=2,<3' 
if [[ ! "$ap_ip" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ || ! "$tcp_port" =~ ^[0-9]{1,5}$ ]]; then
  echo 'AP_IP o TCP_PORT inválidos'; exit 1
fi
if [[ ! -f /etc/selfiq/config.json ]]; then
  AP_IP="$ap_ip" AP_SSID="$ap_ssid" AP_PASSWORD="$ap_password" TCP_PORT="$tcp_port" \
  STA_IFACE="$sta_iface" AP_IFACE="$ap_iface" VIRTUAL_AP="$virtual_ap" WIFI_COUNTRY="$wifi_country" \
  /opt/selfiq/.venv/bin/python - <<'PY'
import os, secrets, sys
sys.path.insert(0, '/opt/selfiq')
from selfiq.models import Config, atomic_json
from dataclasses import asdict
c = Config(
    sta_interface=os.environ['STA_IFACE'], ap_interface=os.environ['AP_IFACE'],
    virtual_ap=os.environ['VIRTUAL_AP'] == 'true', ap_ip=os.environ['AP_IP'],
    ap_ssid=os.environ['AP_SSID'], ap_password=os.environ['AP_PASSWORD'],
    country=os.environ['WIFI_COUNTRY'], setup_channel=6, idle_seconds=300,
    connect_timeout=30, retry_seconds=60, recovery_rounds=4, recovery_attempts=5,
    recovery_retry_seconds=300, offline_ap_delay=30,
    offline_db='/var/lib/selfiq/outbox.sqlite3', offline_max_fraction=0.5,
    offline_reserve_fraction=0.01, offline_reserve_bytes=0,
    offline_max_payload=4096, admin_token=secrets.token_urlsafe(32),
    state_file='/var/lib/selfiq/credentials.json', runtime_dir='/run/selfiq',
    tcp_port=int(os.environ['TCP_PORT']), backend_ws_url='', gateway_id='',
    gateway_token='', gateway_state_file='/var/lib/selfiq/gateway.json',
    influx_url='', influx_bucket='', influx_org='', influx_token='',
)
atomic_json('/etc/selfiq/config.json', asdict(c))
# Falla aquí, no al arrancar el servicio, si algo quedó inválido.
Config.load('/etc/selfiq/config.json')
PY
fi
# Create configuration guidance once; never overwrite a deployed URL/token.
if [[ ! -f /etc/selfiq/backend.env ]]; then
  install -m 600 /dev/null /etc/selfiq/backend.env
fi
# MQTT con TLS, usuario de gateway y ACL. No borra la CA ni las credenciales
# existentes; ver tools/setup_mqtt_security.sh (Fase 1 del plan de seguridad).
# No modifica perfiles Wi-Fi de wlan0 ni las interfaces AP/STA.
install -m 755 "$task_source_dir/tools/setup_mqtt_security.sh" /opt/selfiq/tools/setup_mqtt_security.sh
install -m 755 "$task_source_dir/tools/setup_firewall.sh" /opt/selfiq/tools/setup_firewall.sh
bash /opt/selfiq/tools/setup_mqtt_security.sh
# Config is authoritative on reinstallation; do not silently alter interface mapping/token.
configured_ap="$(/opt/selfiq/.venv/bin/python -c 'import json; print(json.load(open("/etc/selfiq/config.json"))["ap_interface"])')"
configured_ap_ip="$(/opt/selfiq/.venv/bin/python -c 'import json; print(json.load(open("/etc/selfiq/config.json"))["ap_ip"])')"
if [[ ! "$configured_ap" =~ ^[a-zA-Z0-9_-]{1,15}$ ]]; then echo 'Interfaz inválida en config.json'; exit 1; fi
install -d /etc/NetworkManager/conf.d
cat > /etc/NetworkManager/conf.d/90-selfiq-ap.conf <<EOF
[keyfile]
unmanaged-devices=interface-name:$configured_ap
EOF
install -m 644 "$task_source_dir/selfiq.service" /etc/systemd/system/selfiq.service
systemctl daemon-reload
systemctl enable selfiq.service
# Firewall (Fase 5): entrada denegada salvo nodos, AP de aprovisionamiento y SSH.
# IOT_CIDR/ADMIN_CIDR se autodetectan de la Wi-Fi; se pueden pasar por entorno.
IOT_IFACE="$sta_iface" AP_CIDR="${AP_CIDR:-$(python3 -c \
  'import ipaddress,sys; print(ipaddress.ip_network(sys.argv[1]+"/24", strict=False))' "$configured_ap_ip")}" \
  bash /opt/selfiq/tools/setup_firewall.sh
# La instalación no inicia ni reinicia SelfIQ, para proteger la conexión remota.
echo 'Servicio instalado, pero no iniciado. Para iniciarlo: sudo systemctl start selfiq.service'
echo 'Instalado. Estado: sudo systemctl status selfiq --no-pager'
echo "Página: conecte el teléfono a $ap_ssid y abra http://$ap_ip"
echo 'Backend Railway: edite sudo nano /etc/selfiq/backend.env y reinicie selfiq.'
echo 'Token de sucursal: sudo /opt/selfiq/.venv/bin/python /opt/selfiq/tools/configure_backend.py'

echo "Broker MQTT: TLS 8883 para nodos y 1883 solo en localhost para el gateway; sin acceso anónimo."
