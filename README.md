# Edge Gateway Raspberry Pi Zero 2 W — SelfIQ

## Proyecto activo

La implementación está en [`SelfIQ_RPI/`](SelfIQ_RPI/), con entrada en
`selfiq/app.py`. El servicio instalado es **`selfiq.service`**, ejecutado desde
`/opt/selfiq`. Consultar la [guía técnica](SelfIQ_RPI/README.md) para red,
aprovisionamiento, seguridad y protocolo local.

### Instalación y actualización

En una Raspberry dedicada al proyecto, desde la raíz del repositorio:

```bash
cd SelfIQ_RPI
sudo bash install.sh
```

La instalación prepara los servicios para arrancar con el sistema. Puede modificar
la red y cortar SSH; realizarla con acceso de recuperación disponible. El usuario
final normalmente conecta la alimentación y usa el flujo de configuración, no
ejecuta comandos.

Para actualizar una instalación existente desde el código revisado:

```bash
cd SelfIQ_RPI
sudo bash update_registration.sh
sudo systemctl restart selfiq.service
systemctl is-active selfiq.service
```

Editar el repositorio no cambia `/opt/selfiq`. La actualización de código debe
conservar configuración e identidad; no borrar `/etc/selfiq`, `/var/lib/selfiq`
ni la cola SQLite para resolver una desconexión.

El AP usa por defecto el rango privado `192.168.50.0/24`, con HTTP en
`192.168.50.1:80` y TCP de aprovisionamiento en el puerto 5000. Revisar la
configuración instalada antes de asumir direcciones. La antigua referencia a
`192.158.50.1` no corresponde al rango privado utilizado.

Software del nodo **Edge Computing / Gateway IoT** del sistema SelfIQ.

Este repositorio contiene el software ejecutado en una **Raspberry Pi Zero 2 W**, encargada de actuar como punto central de comunicación entre los dispositivos IoT locales y los servicios en la nube.

La Raspberry Pi funciona como:

- broker MQTT local;
- gateway entre la red IoT y la nube;
- capa de procesamiento edge;
- almacenamiento temporal mediante SQLite;
- validador de mensajes;
- gestor de eventos pendientes;
- sincronizador con el backend cloud;
- punto de control de seguridad entre los ESP32 e Internet.

---

## Descripción

La arquitectura de SelfIQ utiliza un modelo híbrido Local/Nube.

Los dispositivos ESP32 no se comunican directamente con Internet.

Todos los módulos IoT se conectan mediante Wi-Fi a una red local y utilizan MQTT para intercambiar información con la Raspberry Pi Zero 2 W.

La Raspberry Pi recibe estos mensajes mediante Mosquitto, procesa y valida la información, almacena temporalmente los eventos y posteriormente los sincroniza con el backend desplegado en la nube.

Esto permite que parte del sistema continúe funcionando incluso cuando se pierde temporalmente la conexión a Internet.

---

# Función dentro de la arquitectura

La Raspberry Pi Zero 2 W es el punto central de la arquitectura IoT local.

```text
              ┌─────────────────────┐
              │     ESP32-CAM       │
              │ Monitoreo repisas   │
              └──────────┬──────────┘
                         │
                         │ MQTT
                         │
              ┌──────────▼──────────┐
              │                     │
              │ Raspberry Pi Zero   │
              │       2 W           │
              │                     │
              │ Mosquitto           │
              │ SQLite              │
              │ Edge Service        │
              │ Sync Service        │
              │                     │
              └───────┬─────┬──────┘
                      ▲     ▲
               MQTT   │     │ MQTT
                      │     │
       ┌──────────────┘     └──────────────┐
       │                                   │
┌──────┴─────────┐                 ┌───────┴──────────┐
│ ESP32 Aforo /  │                 │ ESP32 Guía      │
│ Ambiente       │                 │ LEDs            │
└────────────────┘                 └──────────────────┘

                         │
                         │ HTTPS / TLS
                         ▼

               ┌─────────────────────┐
               │    Backend Cloud    │
               │      FastAPI        │
               │      Railway        │
               └─────────────────────┘
```

## Flujos de datos y comandos

| Flujo | Recorrido |
| --- | --- |
| Telemetría | ESP32 → MQTT local → validación del gateway → cola SQLite → InfluxDB |
| Consulta | App → FastAPI → PostgreSQL/InfluxDB según el recurso |
| Comandos | App → FastAPI → WSS → gateway → MQTT → nodo |
| Snapshot | Solicitud por MQTT → JPEG de cámara por HTTP local → gateway → backend |
| Calibración | Comandos y referencias de cámara gestionados por el flujo de calibración |

El gateway escribe telemetría en InfluxDB; el backend la consulta. Los nodos no
hablan directamente con servicios de nube. El broker operativo utiliza MQTT/TLS
con credenciales por nodo y ACL; no asumir acceso anónimo o un listener 1883.

## Operación desde SSH

```bash
sudo systemctl status selfiq.service --no-pager
sudo journalctl -u selfiq.service -f -o short-iso
```

Consulta local de estado desde la Raspberry:

```bash
curl --fail --silent --show-error http://127.0.0.1/status
```

El estado incluye conexión al backend, estado de registro, errores de
almacenamiento y estado de la outbox cuando está disponible. No publicar la
configuración completa ni tokens administrativos para documentar una prueba.

### Evidencia de nodos sin monitor serial

Con un cliente MQTT autorizado, observar:

```text
selfiq/{branch_id}/{node_id}/capacity_atmosphere/#
selfiq/{branch_id}/{node_id}/shelf_cam/#
selfiq/{branch_id}/{node_id}/shelf_monitor/#
```

Usar el listener, CA y autenticación de la instalación, sin desactivar TLS ni
mostrar contraseñas. `/telemetry` contiene eventos, `/ack` confirma identificadores
de telemetría y `/command/ack` permite correlacionar respuestas a comandos cuando
el protocolo del nodo lo usa.

- **Aforo:** `occupancy`, entradas/salidas, temperatura y humedad; batería cuando esté implementada y desplegada en ese nodo.
- **Cámara:** `roi_occ`, diagnósticos y confirmación de `cfg.set`; correlacionar por `event_id`, ROI, versiones y `req_id`.
- **Guía:** comando, resultado de ejecución y respuesta física del LED.

En el servicio se pueden observar solicitudes de registro de nodos, ampliación de
ACL, configuración solicitada/confirmada o sin ACK, recepción de snapshots y
reenvío al backend. Un comando publicado no demuestra por sí solo ejecución.

## Pérdida de Internet y recuperación

La cola de telemetría permite conservar eventos aceptados localmente mientras
falla la nube y volver a intentar su sincronización. Para comprobarlo:

1. Registrar identificadores de eventos y la hora de inicio.
2. Cortar solo WAN en una red de prueba autorizada, manteniendo LAN, alimentación y broker.
3. Guardar eventos nuevos recibidos localmente durante el corte.
4. Restablecer WAN y observar reconexión.
5. Consultar la base de datos y correlacionar los identificadores seleccionados.

`[INFLUX] … eventos resueltos (enviados o rechazados por registro)` no equivale a
confirmación de que todos se almacenaron. Verificar persistencia mediante consulta
o exportación de la base de datos.

**Snapshots y telemetría tienen garantías distintas:** la última imagen local se
mantiene en memoria y su reenvío puede fallar si el backend está desconectado.
No afirmar que cada fotografía se conserva en la cola durable de telemetría.
Después de recuperar la nube, solicitar una captura nueva y verificarla en la app.

Reiniciar `selfiq.service` no reinicia toda la Raspberry. Para demostrar
conservación de pendientes tras un reinicio, identificar eventos pendientes antes
y comprobarlos después; no basta con observar `active`.

## Desarrollo y pruebas

Desde `SelfIQ_RPI/`, en un entorno de desarrollo:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt httpx 'paho-mqtt>=2,<3'
.venv/bin/python -m unittest discover -s tests -v
```

Las pruebas simuladas no sustituyen comprobar AP+STA, TLS y reconexión con hardware
real. Registrar los resultados de la corrida utilizada, sin reutilizar recuentos
antiguos como resultados actuales.

## Configuración y seguridad

- Código en ejecución: `/opt/selfiq`.
- Configuración y credenciales: `/etc/selfiq`.
- Estado persistente: `/var/lib/selfiq`, según configuración.
- HTTP de aprovisionamiento/administración es local; no exponerlo a Internet.
- HTTPS/WSS de nube y MQTT/TLS local requieren validación y credenciales adecuadas.
- Cambiar red, firewall o aprovisionamiento puede cortar SSH; hacerlo con un plan de recuperación.

La presencia de archivos de autoactualización en preparación no demuestra que un
actualizador esté instalado o probado. La ruta documentada para actualizar código
es `update_registration.sh`.
