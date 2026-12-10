#!/usr/bin/env bash
# Firewall de la Raspberry Pi (SEC-06): entrada por defecto denegada.
# Solo abre lo que los nodos y la administración necesitan. Idempotente.
set -euo pipefail
if [[ $EUID -ne 0 ]]; then echo 'Ejecute: sudo bash setup_firewall.sh'; exit 1; fi

iot_iface="${IOT_IFACE:-wlan0}"
ssh_port="${SSH_PORT:-22}"
iot_cidr="${IOT_CIDR:-}"
admin_cidr="${ADMIN_CIDR:-}"
ap_cidr="${AP_CIDR:-}"
config_file="${SELFIQ_CONFIG:-/etc/selfiq/config.json}"

# El AP debe quedar permitido incluso al ejecutar este script directamente.
# La configuración instalada es autoritativa; sin ella usamos el AP de fábrica.
if [[ -z "$ap_cidr" ]]; then
  ap_cidr="$(python3 - "$config_file" <<'PY'
import ipaddress, json, pathlib, sys
path = pathlib.Path(sys.argv[1])
settings = json.loads(path.read_text()) if path.exists() else {}
ip = ipaddress.ip_address(settings.get('ap_ip', '192.168.50.1'))
if ip.version != 4 or not ip.is_private or str(ip).split('.')[-1] != '1':
    raise SystemExit('AP requiere una IPv4 privada terminada en .1 (/24)')
print(ipaddress.ip_network(f'{ip}/24', strict=False))
PY
)"
fi

valid_cidr() {
  python3 - "$1" <<'PY'
import ipaddress, sys
try:
    ipaddress.ip_network(sys.argv[1], strict=False)
except ValueError:
    raise SystemExit(1)
PY
}

if [[ -z "$iot_cidr" ]]; then
  # La red IoT es la subred de la Wi-Fi de la tienda a la que está unida la RPi.
  iot_cidr="$(ip -4 route show dev "$iot_iface" 2>/dev/null | awk '/proto kernel/ {print $1; exit}')"
fi
if [[ -z "$iot_cidr" ]]; then
  echo "No hay red IPv4 en $iot_iface. Conecte la Wi-Fi o pase IOT_CIDR=192.168.x.0/24."
  exit 1
fi
valid_cidr "$iot_cidr" || { echo "IOT_CIDR inválido: $iot_cidr"; exit 1; }
admin_cidr="${admin_cidr:-$iot_cidr}"
valid_cidr "$admin_cidr" || { echo "ADMIN_CIDR inválido: $admin_cidr"; exit 1; }
if [[ -n "$ap_cidr" ]]; then
  valid_cidr "$ap_cidr" || { echo "AP_CIDR inválido: $ap_cidr"; exit 1; }
fi

# No cortar la sesión SSH con la que se está instalando.
if [[ -n "${SSH_CONNECTION:-}" && "${ALLOW_REMOTE_SSH:-0}" != 1 ]]; then
  ssh_client="${SSH_CONNECTION%% *}"
  if ! python3 - "$ssh_client" "$admin_cidr" <<'PY'
import ipaddress, sys
raise SystemExit(0 if ipaddress.ip_address(sys.argv[1]) in ipaddress.ip_network(sys.argv[2], strict=False) else 1)
PY
  then
    echo "Su SSH viene de $ssh_client, fuera de ADMIN_CIDR=$admin_cidr; se perdería el acceso."
    echo "Repita con ADMIN_CIDR='<red que incluya esa IP>' o ALLOW_REMOTE_SSH=1 si tiene otro acceso."
    exit 1
  fi
fi

if ! command -v nft >/dev/null; then
  apt-get update
  apt-get install -y nftables
fi

# Red del AP de aprovisionamiento: sus clientes también deben llegar al portal
# (80), al TCP de emparejamiento (5000) y al broker (8883).
node_sources="$iot_cidr"
ap_dns=''
if [[ -n "$ap_cidr" ]]; then
  if [[ "$ap_cidr" != "$iot_cidr" ]]; then
    node_sources="{ $iot_cidr, $ap_cidr }"
  fi
  ap_dns="        # DNS del AP de aprovisionamiento (dnsmasq).
        ip saddr $ap_cidr udp dport 53 accept"
fi

install -d -m 755 /etc/nftables.d
cat > /etc/nftables.d/selfiq.nft <<EOF
#!/usr/sbin/nft -f
# Generado por SelfIQ. Red IoT: $iot_cidr; administración: $admin_cidr; AP: ${ap_cidr:-no definido}.
# La primera declaración + delete hace que recargar el archivo sea idempotente.
table inet selfiq
delete table inet selfiq
table inet selfiq {
    chain input {
        type filter hook input priority 0; policy drop;
        iifname "lo" accept
        ct state established,related accept
        ct state invalid drop
        ip protocol icmp accept
        ip6 nexthdr ipv6-icmp accept
        # DHCP (cliente y servidor del AP de aprovisionamiento).
        udp dport { 67, 68 } accept
$ap_dns
        # Administración: SSH solo desde la LAN de administración.
        ip saddr $admin_cidr tcp dport $ssh_port accept
        # Nodos: portal, aprovisionamiento TCP y MQTT/TLS.
        ip saddr $node_sources tcp dport { 80, 5000, 8883 } accept
        # SNTP para validar certificados y mDNS del broker.
        ip saddr $node_sources udp dport { 123, 5353 } accept
        # SEC-06: registrar los intentos no autorizados.
        log prefix "selfiq-drop: " limit rate 5/minute burst 10 packets
    }
    chain forward {
        # La RPi no enruta a los nodos hacia Internet (SEC-01).
        type filter hook forward priority 0; policy drop;
    }
}
EOF

if [[ ! -f /etc/nftables.conf ]]; then
  printf '#!/usr/sbin/nft -f\n' > /etc/nftables.conf
fi
if ! grep -qF 'include "/etc/nftables.d/selfiq.nft"' /etc/nftables.conf; then
  printf '\ninclude "/etc/nftables.d/selfiq.nft"\n' >> /etc/nftables.conf
fi

nft -f /etc/nftables.d/selfiq.nft
systemctl enable nftables.service

echo "Firewall activo: IoT $iot_cidr (AP ${ap_cidr:-sin AP}), administración $admin_cidr, SSH $ssh_port."
echo "Intentos bloqueados se registran con 'selfiq-drop' (journalctl -k | grep selfiq-drop)."
