# SelfIQ · Raspberry Pi Zero 2 W

Gateway local en Python/FastAPI con NetworkManager, hostapd, dnsmasq, MQTT,
cola SQLite y enlace HTTPS/WSS con el backend. Arranca mediante `selfiq.service`
y se ejecuta desde `/opt/selfiq`. SSH se utiliza para desarrollo y soporte, no
como paso habitual del comprador.

La [guía principal del repositorio](../README.md) documenta instalación,
actualización, observación MQTT, snapshots y pruebas de pérdida de Internet.
Este documento amplía red, aprovisionamiento y protocolo local.

## Parámetros

| Parámetro | Valor |
|---|---|
| SSID de configuración | SelfIQ-Admi |
| Contraseña | Usar la configurada para el equipo; no publicarla en evidencias |
| IP AP | 192.168.50.1/24 |
| HTTP | http://192.168.50.1 (puerto 80) |
| TCP ESP32 | 192.168.50.1:5000 |
| Máximo de estaciones AP | 8 |
| Cierre por inactividad | 300 segundos tras conectar STA |

192.158.50.1 era una IP pública; se cambia a 192.168.50.1.
Si la tienda ya usa 192.168.50.0/24 cambia ap_ip en config.json y RPI_IP_SETUP
al mismo rango privado libre. El programa rechaza solapar ese rango con STA.

## Flujo

> Actualización de recuperación Wi-Fi (ESP32-CAM): la primera configuración no
> abre emparejamiento. Un cambio verificado de SSID/contraseña abre AP + STA/TCP
> por 10 minutos para entregar las credenciales ya guardadas. El botón
> **Actualizar Wi-Fi de dispositivos** (`wifi.update` por WSS, o
> `POST /admin/wifi/update` con token administrativo local) reabre esa ventana
> sin solicitar contraseña ni registrar nodos. La RPI exige que esté activo el
> perfil de esas credenciales. `tcp.enable` conserva sus 120 s para altas;
> `tcp.disable` no cancela una actualización Wi-Fi en curso. Estas ventanas
> tienen plazo fijo, no extensible por solicitudes de los nodos. Las
> credenciales solo se entregan por el TCP local, nunca por WSS/backend.
>
> Para actualizar un servicio instalado: `sudo bash update_registration.sh`
> desde este directorio. Cambiar el código del repositorio no actualiza
> `/opt/selfiq`. Conservar configuración e identidad; no ejecutar instalación
> completa ni borrar NVS de la CAM para recuperar su conexión.

1. Arranque: carga el último perfil verificado e intenta conectar con DHCP.
2. Sin configuración válida o si falla la conexión: levanta AP y DHCP. El
   usuario se conecta a SelfIQ-Admi y abre la URL indicada. No es un portal
   cautivo con apertura automática; la página no necesita Internet.
3. El usuario envía SSID/contraseña para Wi-Fi Personal WPA2.
4. Comprueba conexión local e IP; no exige Internet ni valida el backend.
   Solo después guarda el perfil actual en /var/lib/selfiq/credentials.json.
5. En la primera configuración apaga AP/TCP: **Agregar dispositivo** abre la
   ventana de alta de 120 s. Al reemplazar una red guardada, abre la ventana
   independiente de actualización de credenciales de 600 s.
6. Las ventanas tienen plazo fijo; las solicitudes no las extienden. Después
   cierra clientes y servidor TCP, DHCP y AP; STA queda conectada. Un ACK
   confirma recepción del mensaje, no que la ESP ya conectó al Wi-Fi definitivo.
7. Sin credenciales verificadas, el AP no vence: el usuario aún debe configurar.
   Si STA cae, vuelve a AP y reintenta el perfil guardado cada 60 s.
8. En arranque posterior con credenciales que funcionan, entra directamente
   a STA sin AP. Se puede reabrir por endpoint administrativo.

## Firewall y red de configuración

`install.sh` instala el firewall. Al ejecutar `tools/setup_firewall.sh`
directamente, también se permite automáticamente la red `/24` de `ap_ip` en
`/etc/selfiq/config.json` (sin configuración instalada: `192.168.50.0/24`).
No hace falta indicar `AP_CIDR`; sigue disponible como override explícito.
Esto habilita HTTP 80, TCP 5000, MQTT/TLS 8883, DNS UDP 53 y los servicios
UDP 123/5353 para clientes del AP. SSH sigue restringido a `ADMIN_CIDR`.

Para corregir instalaciones anteriores, desde este directorio actualizado:

```bash
sudo bash tools/setup_firewall.sh
```

Si se configuraron redes personalizadas, pasar los mismos `IOT_CIDR` y
`ADMIN_CIDR` usados originalmente. El script regenera las reglas SelfIQ.
`update_registration.sh` copia el script corregido a `/opt/selfiq/tools`,
pero no reaplica reglas automáticamente para no cambiar permisos de
administración existentes. Ejecutarlo no requiere reiniciar SelfIQ.

## AP+STA con una radio

Modo por defecto: wlan0 para STA y uap0 virtual para AP. La misma radio trabaja
con ambos en un único canal 2.4 GHz. Durante la comprobación se baja el AP para
permitir escaneo/asociación STA y luego se abre en el canal de la conexión.
El teléfono y las ESP pueden tener que reconectar. Un cambio de canal del
router también requiere reiniciar el AP.

Este modo depende del firmware/controlador de la Zero 2 W y no se ha probado
físicamente aquí. No se garantiza AP+STA por el solo hecho de ejecutar Python.
Consulta `sudo bash tools/diagnose.sh`, especialmente `iw list`. Incluso si
anuncia una combinación compatible, debes ejecutar las pruebas físicas.
Si STA funciona pero AP+STA no, el programa conserva la conexión/credenciales
verificadas y deja un error; NO desconecta una STA válida para fingir éxito.

Alternativa con dos radios: wlan0 STA y un Wi-Fi USB que soporte AP en wlan1.
La instalación admite esa configuración, evitando compartir canal. Verifica
los nombres con iw dev; una Zero 2 W necesita conexión USB OTG adecuada.

## Preparar e instalar (lo hace el desarrollador antes de entregar)

Destinado a Raspberry Pi OS Lite Bookworm o posterior con NetworkManager.
No mezcles este servicio con una instalación antigua de dhcpcd/RaspAP u otros
servicios que controlen las mismas interfaces. Se asume una Raspberry dedicada
al proyecto. El instalador detiene los servicios globales hostapd/dnsmasq para
usar instancias propias; no borra perfiles ajenos de NetworkManager.
Requiere Internet para descargar apt/pip. La ejecución de estos comandos en una
instalación concreta debe verificarse con sus logs; esta guía no acredita por sí
sola una instalación nueva.

Configura país Wi-Fi, usuario y SSH al grabar la imagen con Raspberry Pi Imager.
Para entregar el producto, no pongas Wi-Fi del cliente en Imager; instala y
prueba esta aplicación antes, usando Ethernet USB o una red de desarrollo.
Con SSH habilitado para pruebas puedes entrar al AP o a la IP STA usando
credenciales SSH propias. El SSID/AP no crea una cuenta SSH ni habilita acceso
root por SSH. No hay pasos de SSH para el comprador.

```bash
tar -xzf SelfIQ_RPI.tar.gz
cd SelfIQ_RPI
sudo bash install.sh
```

El inicio puede cortar la sesión SSH por Wi-Fi. Usa consola local o Ethernet
para la primera instalación. Por defecto país MX; configura otro si corresponde:
```bash
sudo WIFI_COUNTRY=MX bash install.sh
```
Dos radios, en instalación nueva:
```bash
sudo STA_IFACE=wlan0 AP_IFACE=wlan1 VIRTUAL_AP=false bash install.sh
```
Si ya existe /etc/selfiq/config.json, el instalador conserva ese archivo, token
y nombres de interfaces. Para cambiar de modo edítalo y vuelve a ejecutar el
instalador para sincronizar la regla unmanaged de NetworkManager. Cambios
normales de CA/tiempos solo necesitan reiniciar el servicio.

```bash
sudo systemctl status selfiq --no-pager
sudo journalctl -u selfiq -f
sudo systemctl restart selfiq
```

## Redes empresariales

Implementado WPA2 Enterprise PEAP/MSCHAPv2 con usuario/contraseña. No es soporte
universal de toda red corporativa. Obtén del administrador la CA y el dominio
del RADIUS; no se inventan parámetros para UABC. Instala CA si usa una privada,
y ajusta /etc/selfiq/config.json, por ejemplo:
```json
"enterprise_ca": "/etc/selfiq/empresa-ca.pem",
"enterprise_domain": "radius.empresa.example"
```
Estos son ejemplos, no los datos de una red real. El archivo CA debe ser legible
por root. Si usa CA pública puede bastar /etc/ssl/certs/ca-certificates.crt con
el dominio correcto. Reinicia selfiq. El formulario solo pide los tres campos
que solicitaste; bloquea Enterprise hasta preparar la configuración del RADIUS.
La ESP también necesita la CA/configuración EAP en su firmware: el protocolo
actual no transmite esos parámetros. EAP-TLS, portales cautivos, políticas de
registro MAC o redes exclusivamente 5 GHz quedan fuera de este primer alcance.

## Protocolo binario

| Campo | Tamaño | Significado |
|---|---|---|
| HEADER | 2 bytes, big endian | ABCD petición; 5433 ACK/respuesta/NACK |
| LEN | 1 byte | Bytes restantes: byte tipo/acción + DATA |
| TYPE/ACTION | 1 byte | (TYPE_FRAME << 4) \| ACTION |
| DATA | LEN-1 bytes | Payload o TLVs |

NACK es la excepción fija `54 33 FF FF 00`, no 255 bytes de contenido.
Se conserva cómo tu ESP32 realmente genera NACK: usa header ACK, no CAFE.
Petición: `AB CD 02 01 00` (tipo 0, acción 1).
Respuesta Personal: `54 33 LEN 12 [69 len SSID] [70 len contraseña]`.
Respuesta Enterprise: `54 33 LEN 22 [69 len SSID] [75 len usuario] [70 len contraseña]`.
ACK de recepción ESP: `54 33 02 30 01`.
IDs/longitudes binarios; strings UTF-8 sin terminador NUL.
SSID máximo 32 bytes; Personal password 8–63; Enterprise user 1–31 y password
1–64. DATA máxima 160; LEN máxima usada por parser 161. No serialices el struct
C directamente: el padding y los bitfields no son el formato de red.

Las notas en `esp32/CAMBIOS.md` y `esp32/reemplazos.c` son material de referencia.
Para evaluar compatibilidad, comprobar el firmware realmente instalado y su
registro en el gateway; no asumir que esos adjuntos reflejan el estado actual de
los repositorios independientes de los nodos.

## Reabrir AP desde soporte local

POST /admin/ap/enable requiere X-SelfIQ-Token. El token se genera al instalar y
queda en /etc/selfiq/config.json (root, modo 600). No se publica en la página.
Desde una sesión SSH de desarrollo en la Raspberry:
```bash
sudo /opt/selfiq/.venv/bin/python - <<'PY'
import json, urllib.request
c = json.load(open('/etc/selfiq/config.json'))
r = urllib.request.Request('http://127.0.0.1/admin/ap/enable', data=b'',
    headers={'X-SelfIQ-Token': c['admin_token']}, method='POST')
print(urllib.request.urlopen(r).read().decode())
PY
```
La app del sistema utiliza el backend y el canal WSS del gateway para sus
operaciones; no debe llevar el token administrativo local. Para soporte directo,
usar SSH o un túnel autorizado y no publicar el HTTP administrativo en Internet.
El HTTP local no ofrece TLS; esto es distinto de los enlaces MQTT/TLS y HTTPS/WSS.
La página funciona solo para clientes AP/localhost; desde LAN exige el token.
No activa NAT: el AP sirve para configuración, no para compartir Internet.

## Pruebas

En tu computadora (sin tocar interfaces de red):
```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt httpx 'paho-mqtt>=2,<3'
.venv/bin/python -m unittest discover -s tests -v
```
Registrar la salida y el número real de pruebas de cada corrida; no se fija aquí
un recuento antiguo. Las suites cubren aprovisionamiento, validación, red simulada,
almacenamiento, enlace y comandos según los archivos de `tests/`.
Las pruebas de red con adaptadores simulados no acreditan brcmfmac, DHCP ni PEAP
en hardware.

Prueba física antes de entregar:
1. Arranca sin credenciales: teléfono ve AP y obtiene IP .10–.200; abre página.
2. Envía contraseña incorrecta: vuelve AP; no se reemplaza el perfil válido.
3. Envía contraseña correcta: obtiene IP STA. En primera configuración se cierra AP/TCP; abrir la ventana de alta explícitamente para agregar un nodo.
4. En una computadora conectada al AP ejecuta:
   `python3 tools/esp_simulator.py --fragment` (no imprime contraseña).
5. Probar registro del firmware instalado y recuperación de su configuración NVS; Enterprise requiere configuración compatible en ambos extremos.
6. Verificar el cierre al vencer la ventana utilizada: 120 s para altas o 600 s para actualización Wi-Fi; no confundirlas con el parámetro general de inactividad.
7. Reinicia: usa credenciales sin AP. Apaga el router: AP vuelve.
8. Prueba /admin/ap/enable. Comprueba que un cliente LAN sin token recibe 403.

Archivos de estado: /var/lib/selfiq/credentials.json y perfiles NetworkManager
selfiq-sta-a/b, accesibles a root. El slot inactivo puede conservar un perfil
anterior/de prueba, pero no se selecciona al arranque. No se registran
contraseñas en HTTP/TCP. La contraseña fija del AP es compartida entre productos:
para una versión comercial conviene emparejamiento y clave propia por equipo.

Referencias de configuración:
- https://www.raspberrypi.com/documentation/computers/configuration.html
- https://networkmanager.dev/docs/api/latest/nm-settings-nmcli.html
- https://docs.raspap.com/features-experimental/ap-sta/
