#!/usr/bin/env bash
# Fase 1 del plan de seguridad: broker MQTT con TLS, sin anónimos y ACL.
# Idempotente: conserva la CA, el certificado de servidor y la contraseña del
# gateway si ya existen. No borra usuarios de nodos que se agreguen después.
set -euo pipefail
if [[ $EUID -ne 0 ]]; then echo 'Ejecute: sudo bash setup_mqtt_security.sh'; exit 1; fi

config_json="${CONFIG_JSON:-/etc/selfiq/config.json}"
cert_dir="${CERT_DIR:-/etc/mosquitto/certs}"
mqtt_env="${MQTT_ENV:-/etc/selfiq/mqtt.env}"
passwd_file="${PASSWD_FILE:-/etc/mosquitto/selfiq.passwd}"
acl_file="${ACL_FILE:-/etc/mosquitto/selfiq.acl}"
conf_file="${CONF_FILE:-/etc/mosquitto/conf.d/00-selfiq.conf}"

read_config() {
  python3 - "$config_json" "$1" <<'PY'
import json, sys
try:
    with open(sys.argv[1]) as f:
        value = json.load(f).get(sys.argv[2], '')
except (OSError, ValueError):
    value = ''
print(value if isinstance(value, str) else '')
PY
}

ap_ip="${AP_IP:-}"
gateway_id="${GATEWAY_ID:-}"
if [[ -f "$config_json" ]]; then
  ap_ip="${ap_ip:-$(read_config ap_ip)}"
  gateway_id="${gateway_id:-$(read_config gateway_id)}"
fi
ap_ip="${ap_ip:-192.168.50.1}"
gateway_id="${gateway_id:-local}"
[[ "$ap_ip" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || { echo "IP AP inválida: $ap_ip"; exit 1; }
[[ "$gateway_id" =~ ^[a-zA-Z0-9_-]{1,64}$ ]] || { echo "gateway_id inválido: $gateway_id"; exit 1; }
gw_user="gw-$gateway_id"

# 755: el usuario mosquitto debe poder entrar a la carpeta; la llave sigue en 600.
install -d -m 755 "$cert_dir"
install -d -m 700 /etc/selfiq

# --- CA local de SelfIQ (se conserva entre reinstalaciones) ---
if [[ ! -f "$cert_dir/ca.key" || ! -f "$cert_dir/ca.crt" ]]; then
  openssl genrsa -out "$cert_dir/ca.key" 4096
  openssl req -x509 -new -nodes -key "$cert_dir/ca.key" -sha256 -days 3650 \
    -out "$cert_dir/ca.crt" -subj '/CN=SelfIQ Local CA/O=SelfIQ'
fi
chmod 600 "$cert_dir/ca.key"
chmod 644 "$cert_dir/ca.crt"

# --- Certificado de servidor con SAN para la IP del AP ---
if [[ ! -f "$cert_dir/server.crt" || ! -f "$cert_dir/server.key" \
      || "$(cat "$cert_dir/.ap_ip" 2>/dev/null || true)" != "$ap_ip" ]]; then
  openssl genrsa -out "$cert_dir/server.key" 2048
  openssl req -new -key "$cert_dir/server.key" -out "$cert_dir/server.csr" \
    -subj '/CN=selfiq-gateway/O=SelfIQ'
  cat > "$cert_dir/server.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:selfiq.local,DNS:selfiq-gateway.local,DNS:localhost,IP:$ap_ip,IP:127.0.0.1
EOF
  openssl x509 -req -in "$cert_dir/server.csr" -CA "$cert_dir/ca.crt" \
    -CAkey "$cert_dir/ca.key" -CAcreateserial -out "$cert_dir/server.crt" \
    -days 1825 -sha256 -extfile "$cert_dir/server.ext"
  rm -f "$cert_dir/server.csr" "$cert_dir/server.ext"
  printf '%s\n' "$ap_ip" > "$cert_dir/.ap_ip"
  chmod 600 "$cert_dir/.ap_ip"
fi
chown mosquitto:mosquitto "$cert_dir/server.key" 2>/dev/null || true
chmod 600 "$cert_dir/server.key"
chmod 644 "$cert_dir/server.crt" "$cert_dir/ca.crt"

# --- Usuario y contraseña del gateway ---
if [[ ! -f "$mqtt_env" ]]; then
  umask 077
  cat > "$mqtt_env" <<EOF
SELFIQ_MQTT_HOST=127.0.0.1
SELFIQ_MQTT_PORT=8883
SELFIQ_MQTT_CA=$cert_dir/ca.crt
SELFIQ_MQTT_USER=$gw_user
SELFIQ_MQTT_PASSWORD=$(openssl rand -hex 32)
EOF
fi
chmod 600 "$mqtt_env"
# Migra instalaciones previas: el gateway usa TLS en loopback, no el 1883 plano.
sed -i "s|^SELFIQ_MQTT_HOST=.*|SELFIQ_MQTT_HOST=127.0.0.1|" "$mqtt_env"
sed -i "s|^SELFIQ_MQTT_PORT=.*|SELFIQ_MQTT_PORT=8883|" "$mqtt_env"
if grep -q '^SELFIQ_MQTT_CA=' "$mqtt_env"; then
  sed -i "s|^SELFIQ_MQTT_CA=.*|SELFIQ_MQTT_CA=$cert_dir/ca.crt|" "$mqtt_env"
else
  printf 'SELFIQ_MQTT_CA=%s\n' "$cert_dir/ca.crt" >> "$mqtt_env"
fi
# shellcheck disable=SC1090
set -a; . "$mqtt_env"; set +a
if [[ "${SELFIQ_MQTT_USER:-}" != "$gw_user" ]]; then
  umask 077
  sed -i "s/^SELFIQ_MQTT_USER=.*/SELFIQ_MQTT_USER=$gw_user/" "$mqtt_env"
  sed -i "s/^SELFIQ_MQTT_PASSWORD=.*/SELFIQ_MQTT_PASSWORD=$(openssl rand -hex 32)/" "$mqtt_env"
  # shellcheck disable=SC1090
  set -a; . "$mqtt_env"; set +a
fi

# Mosquitto 2.1 exige que los archivos de secretos pertenezcan al usuario del
# servicio. Se genera en un temporal root y se instala como mosquitto:mosquitto.
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
if [[ -f "$passwd_file" ]]; then cat "$passwd_file" > "$work_dir/passwd"; else : > "$work_dir/passwd"; fi
chmod 600 "$work_dir/passwd"
mosquitto_passwd -b "$work_dir/passwd" "$SELFIQ_MQTT_USER" "$SELFIQ_MQTT_PASSWORD"
install -o mosquitto -g mosquitto -m 600 "$work_dir/passwd" "$passwd_file"

# --- ACL: el gateway administra toda la jerarquía SelfIQ ---
cat > "$acl_file" <<EOF
# Gateway SelfIQ: lectura y escritura de su árbol MQTT.
user $gw_user
topic readwrite selfiq/#

# Los usuarios de nodo se agregan al registrar cada nodo (Fase 2):
# topic write selfiq/<branch>/<node>/+/telemetry
EOF
chown mosquitto:mosquitto "$acl_file"
chmod 600 "$acl_file"

# Retira configuraciones legadas que abren el broker en claro o sin credencial.
# Se renombran (no se borran) para poder revertir.
for legacy in /etc/mosquitto/conf.d/*.conf; do
  [[ -e "$legacy" ]] || continue
  [[ "$legacy" == "$conf_file" ]] && continue
  if grep -qE '^[[:space:]]*(allow_anonymous[[:space:]]+true|listener[[:space:]]+1883([[:space:]]|$))' "$legacy"; then
    mv "$legacy" "$legacy.disabled"
    echo "Configuración MQTT legada desactivada: $legacy -> $legacy.disabled"
  fi
done

# --- Broker: un solo listener TLS; el gateway entra por loopback ---
# Sin per_listener_settings: otros archivos de conf.d cargan antes y Mosquitto
# exige que esa opción sea la primera de seguridad. Los ajustes globales de
# autenticación aplican a todos los listeners, incluido cualquier legado.
cat > "$conf_file" <<EOF
# SelfIQ: MQTT sobre TLS, sin anónimos.
allow_anonymous false
password_file $passwd_file
acl_file $acl_file

listener 8883
cafile $cert_dir/ca.crt
certfile $cert_dir/server.crt
keyfile $cert_dir/server.key
tls_version tlsv1.2
EOF
# Retira la configuración anterior de SelfIQ (anónima en 1883).
if [[ "$conf_file" != /etc/mosquitto/conf.d/selfiq.conf ]]; then
  rm -f /etc/mosquitto/conf.d/selfiq.conf
fi

install -d /etc/systemd/system/mosquitto.service.d
cat > /etc/systemd/system/mosquitto.service.d/selfiq.conf <<'DROPIN'
[Service]
Restart=on-failure
RestartSec=5
DROPIN
systemctl daemon-reload
systemctl enable mosquitto.service >/dev/null 2>&1 || true
if ! systemctl restart mosquitto.service; then
  echo 'Aviso: Mosquitto no arrancó; revise: sudo journalctl -u mosquitto -n 40 --no-pager'
fi

# --- Pruebas de humo (opcionales, requieren el broker en marcha) ---
if systemctl is-active --quiet mosquitto.service; then
  if mosquitto_pub -h 127.0.0.1 -p 8883 --cafile "$cert_dir/ca.crt" \
        -t selfiq/test -m x >/dev/null 2>&1; then
    echo 'ERROR: el broker aceptó una conexión sin credenciales.'; exit 1
  fi
  if ! mosquitto_pub -h 127.0.0.1 -p 8883 --cafile "$cert_dir/ca.crt" \
        -u "$SELFIQ_MQTT_USER" -P "$SELFIQ_MQTT_PASSWORD" \
        -t selfiq/test -m x >/dev/null 2>&1; then
    echo 'ERROR: el gateway no pudo publicar con su credencial.'; exit 1
  fi
  echo 'Broker MQTT: anónimo rechazado; gateway autenticado por TLS.'
fi
echo "MQTT/TLS listo: 8883 en todas las interfaces (nodos) y gateway por TLS en 127.0.0.1:8883."
echo "Credenciales del gateway: $mqtt_env (600). CA para nodos: $cert_dir/ca.crt"
echo 'Nota: el firewall que restringe el 8883 a la red IoT es la Fase 5.'
