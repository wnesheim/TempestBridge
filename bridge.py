#!/usr/bin/env python3
"""
Weatherflow Tempest → SmartThings Edge Bridge
=============================================
Listens on UDP 50222 for Tempest broadcasts, streams data to SmartThings
Edge drivers via persistent TCP connections (discovered via mDNS), and
optionally publishes decoded observations to an MQTT broker.

Usage:
    python3 bridge.py [--port PORT] [--mdns-ip IP] [--log-level LEVEL]
                      [--mqtt-host HOST] [--mqtt-port PORT] [--mqtt-user USER]
                      [--mqtt-password PASSWORD] [--mqtt-topic-prefix PREFIX]
                      [--mqtt-tls] [--ha-discovery]

MQTT topics published (when --mqtt-host is set):
    <prefix>/status                 "online" / "offline" (retained)
    <prefix>/obs_st/raw             full raw JSON from Tempest
    <prefix>/obs_st/temperature_c   air temperature in °C
    <prefix>/obs_st/temperature_f   air temperature in °F
    <prefix>/obs_st/humidity        relative humidity %
    <prefix>/obs_st/pressure_mbar   station pressure in mbar
    <prefix>/obs_st/pressure_inhg   station pressure in inHg
    <prefix>/obs_st/illuminance     illuminance in lux
    <prefix>/obs_st/uv_index        UV index
    <prefix>/obs_st/wind_speed_ms   wind speed in m/s
    <prefix>/obs_st/wind_speed_kn   wind speed in knots
    <prefix>/obs_st/wind_speed_mph  wind speed in mph
    <prefix>/obs_st/wind_speed_kmh  wind speed in km/h
    <prefix>/obs_st/wind_direction  wind direction in degrees
    <prefix>/obs_st/wind_cardinal   wind direction as cardinal (N, NNE, ...)
    <prefix>/obs_st/rain_rate_mmpm  rain rate in mm/min
    <prefix>/obs_st/rain_accum_mm   daily rain accumulation in mm
    <prefix>/obs_st/battery         battery voltage

Requirements:
    Python 3.8+
    pip install zeroconf paho-mqtt
"""

import argparse
import json
import logging
import math
import socket
import socketserver
import ssl
import threading
import time

try:
    from zeroconf import ServiceInfo, Zeroconf
    HAS_ZEROCONF = True
except ImportError:
    HAS_ZEROCONF = False

try:
    import paho.mqtt.client as mqtt
    HAS_MQTT = True
except ImportError:
    HAS_MQTT = False

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-7s  %(message)s',
    datefmt='%Y-%m-%dT%H:%M:%S',
)
log = logging.getLogger('tempest-bridge')

TEMPEST_UDP_PORT  = 50222
MDNS_SERVICE_TYPE = '_tempest._tcp.local.'
MDNS_SERVICE_NAME = 'SmartThings Tempest Bridge._tempest._tcp.local.'
# Host name for the SRV target / A record. Without an explicit server name,
# zeroconf uses the instance name (with spaces), which some resolvers
# (including the SmartThings hub) fail to resolve to an address.
MDNS_HOST_NAME    = 'tempest-bridge.local.'
FORWARD_TYPES     = {'obs_st'}

# Thread-safe set of connected TCP clients
clients_lock = threading.Lock()
clients: set = set()

# Global MQTT client (None if not configured)
mqtt_client   = None
mqtt_prefix   = 'tempest'
mqtt_connected = False


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def degrees_to_cardinal(deg: float) -> str:
    dirs = ['N','NNE','NE','ENE','E','ESE','SE','SSE',
            'S','SSW','SW','WSW','W','WNW','NW','NNW']
    return dirs[round(deg / 22.5) % 16]

def round2(v, n=2):
    return round(v, n) if v is not None else None


# ---------------------------------------------------------------------------
# obs_st decoder
# Array layout (1-based in Tempest docs, 0-based here):
#  0  time_epoch          9  relative_humidity
#  1  wind_lull_ms       10  illuminance_lux
#  2  wind_avg_ms        11  uv_index
#  3  wind_gust_ms       12  solar_radiation
#  4  wind_direction_deg 13  rain_accum_mm
#  5  wind_interval_s    14  precip_type
#  6  pressure_mbar      15  strike_dist_km
#  7  air_temp_c         16  strike_count
#  8  relative_humidity  17  battery_v
#                        18  report_interval_min
# ---------------------------------------------------------------------------

def decode_obs_st(msg: dict) -> dict:
    """Return a flat dict of decoded, unit-converted values from an obs_st message."""
    obs = msg.get('obs')
    if not obs or not obs[0]:
        return {}
    o = obs[0]

    def get(i, default=None):
        try:
            return o[i]
        except (IndexError, TypeError):
            return default

    temp_c      = get(7)
    temp_f      = round2(temp_c * 9/5 + 32) if temp_c is not None else None
    pressure    = get(6)
    wind_ms     = get(2)
    wind_dir    = get(4)
    rain_acc    = get(13, 0)
    interval    = get(18, 1) or 1

    return {
        'temperature_c':  round2(temp_c),
        'temperature_f':  temp_f,
        'humidity':       round2(get(8), 1),
        'pressure_mbar':  round2(pressure, 1),
        'pressure_inhg':  round2(pressure * 0.02953) if pressure is not None else None,
        'illuminance':    round2(get(10), 0),
        'uv_index':       round2(get(11), 1),
        'wind_speed_ms':  round2(wind_ms, 2),
        'wind_speed_kn':  round2(wind_ms * 1.94384) if wind_ms is not None else None,
        'wind_speed_mph': round2(wind_ms * 2.23694) if wind_ms is not None else None,
        'wind_speed_kmh': round2(wind_ms * 3.6)     if wind_ms is not None else None,
        'wind_direction': wind_dir,
        'wind_cardinal':  degrees_to_cardinal(wind_dir) if wind_dir is not None else None,
        'rain_rate_mmpm': round2(rain_acc / interval, 3),
        'rain_accum_mm':  round2(rain_acc, 2),
        'battery':        round2(get(17), 3),
    }



# ---------------------------------------------------------------------------
# Home Assistant MQTT Auto-Discovery
# ---------------------------------------------------------------------------
# HA discovery topic format:
#   homeassistant/<component>/tempest/<object_id>/config
# Each sensor config is published once (retained) when the bridge connects.
# ---------------------------------------------------------------------------

# Defines every sensor HA should create.
# Fields:
#   key          - matches obs_st/<key> topic suffix
#   name         - friendly name shown in HA
#   component    - HA component type (sensor)
#   device_class - HA device class (sets icon + unit handling)
#   state_class  - measurement | total_increasing | total
#   unit         - unit_of_measurement string
#   icon         - optional mdi icon override
HA_SENSORS = [
    dict(key='temperature_c',  name='Temperature',           component='sensor',
         device_class='temperature',         state_class='measurement',
         unit='°C'),
    dict(key='temperature_f',  name='Temperature (F)',        component='sensor',
         device_class='temperature',         state_class='measurement',
         unit='°F'),
    dict(key='humidity',       name='Humidity',               component='sensor',
         device_class='humidity',            state_class='measurement',
         unit='%'),
    dict(key='pressure_mbar',  name='Pressure (mbar)',        component='sensor',
         device_class='atmospheric_pressure',state_class='measurement',
         unit='hPa'),
    dict(key='pressure_inhg',  name='Pressure (inHg)',        component='sensor',
         device_class='atmospheric_pressure',state_class='measurement',
         unit='inHg'),
    dict(key='illuminance',    name='Illuminance',            component='sensor',
         device_class='illuminance',         state_class='measurement',
         unit='lx'),
    dict(key='uv_index',       name='UV Index',               component='sensor',
         device_class='irradiance',          state_class='measurement',
         unit='UV index',  icon='mdi:sun-wireless'),
    dict(key='wind_speed_ms',  name='Wind Speed (m/s)',       component='sensor',
         device_class='wind_speed',          state_class='measurement',
         unit='m/s'),
    dict(key='wind_speed_kn',  name='Wind Speed (knots)',     component='sensor',
         device_class='wind_speed',          state_class='measurement',
         unit='kn'),
    dict(key='wind_speed_mph', name='Wind Speed (mph)',       component='sensor',
         device_class='wind_speed',          state_class='measurement',
         unit='mph'),
    dict(key='wind_speed_kmh', name='Wind Speed (km/h)',      component='sensor',
         device_class='wind_speed',          state_class='measurement',
         unit='km/h'),
    dict(key='wind_direction', name='Wind Direction',         component='sensor',
         device_class=None,                  state_class='measurement',
         unit='°',         icon='mdi:compass-rose'),
    dict(key='wind_cardinal',  name='Wind Cardinal',          component='sensor',
         device_class=None,                  state_class=None,
         unit=None,        icon='mdi:compass-rose'),
    dict(key='rain_rate_mmpm', name='Rain Rate',              component='sensor',
         device_class='precipitation_intensity', state_class='measurement',
         unit='mm/min'),
    dict(key='rain_accum_mm',  name='Rain Accumulation',      component='sensor',
         device_class='precipitation',       state_class='total_increasing',
         unit='mm'),
    dict(key='battery',        name='Battery',                component='sensor',
         device_class='voltage',             state_class='measurement',
         unit='V'),
]


def publish_ha_discovery(client, prefix: str):
    """Publish HA MQTT discovery config for every Tempest sensor."""

    device = {
        'identifiers':    ['weatherflow_tempest'],
        'name':           'Weatherflow Tempest',
        'model':          'Tempest',
        'manufacturer':   'Weatherflow',
        'sw_version':     '1.0',
    }

    availability = {
        'topic':               f'{prefix}/status',
        'payload_available':   'online',
        'payload_not_available': 'offline',
    }

    for sensor in HA_SENSORS:
        key        = sensor['key']
        object_id  = f'tempest_{key}'
        disco_topic = f'homeassistant/{sensor["component"]}/tempest/{object_id}/config'

        config = {
            'name':               sensor['name'],
            'unique_id':          object_id,
            'state_topic':        f'{prefix}/obs_st/{key}',
            'availability':       availability,
            'device':             device,
            'platform':           'mqtt',
        }

        if sensor.get('device_class'):
            config['device_class'] = sensor['device_class']
        if sensor.get('state_class'):
            config['state_class'] = sensor['state_class']
        if sensor.get('unit'):
            config['unit_of_measurement'] = sensor['unit']
        if sensor.get('icon'):
            config['icon'] = sensor['icon']

        client.publish(disco_topic, json.dumps(config), retain=True)
        log.debug(f'HA discovery: {disco_topic}')

    log.debug(f'HA discovery: published {len(HA_SENSORS)} sensor configs')


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------

def mqtt_publish(topic_suffix: str, payload, retain: bool = False):
    """Publish a single value to <prefix>/<topic_suffix>."""
    global mqtt_client, mqtt_connected
    if not mqtt_client or not mqtt_connected:
        return
    topic = f'{mqtt_prefix}/{topic_suffix}'
    if isinstance(payload, float) and math.isnan(payload):
        return
    mqtt_client.publish(topic, str(payload) if payload is not None else '', retain=retain)


def mqtt_publish_obs(msg: dict):
    """Decode obs_st and publish each field plus the raw JSON."""
    mqtt_publish('obs_st/raw', json.dumps(msg))
    decoded = decode_obs_st(msg)
    for key, val in decoded.items():
        if val is not None:
            mqtt_publish(f'obs_st/{key}', val)
    log.debug(f'MQTT: published {len(decoded)} obs_st fields')


def setup_mqtt(args) -> bool:
    """Connect to MQTT broker. Returns True if successful."""
    global mqtt_client, mqtt_prefix, mqtt_connected

    if not HAS_MQTT:
        log.error('paho-mqtt not installed — pip install paho-mqtt')
        return False

    mqtt_prefix = args.mqtt_topic_prefix.rstrip('/')

    def on_connect(client, userdata, flags, reason_code, properties):
        global mqtt_connected
        if reason_code == 0:
            mqtt_connected = True
            log.info(f'MQTT connected to {args.mqtt_host}:{args.mqtt_port}')
            client.publish(f'{mqtt_prefix}/status', 'online', retain=True)
            if args.ha_discovery:
                publish_ha_discovery(client, mqtt_prefix)
        else:
            log.warning(f'MQTT connect failed: {reason_code}')

    def on_disconnect(client, userdata, flags, reason_code, properties):
        global mqtt_connected
        if not mqtt_connected:
            return
        mqtt_connected = False
        log.warning(f'MQTT disconnected: rc={reason_code}')

    client = mqtt.Client(client_id='tempest-bridge', callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect    = on_connect
    client.on_disconnect = on_disconnect

    client.will_set(f'{mqtt_prefix}/status', 'offline', retain=True)

    if args.mqtt_user:
        client.username_pw_set(args.mqtt_user, args.mqtt_password or '')

    if args.mqtt_tls:
        client.tls_set(cert_reqs=ssl.CERT_REQUIRED)

    try:
        client.connect(args.mqtt_host, args.mqtt_port, keepalive=60)
        client.loop_start()   # background thread
        mqtt_client = client
        return True
    except Exception as e:
        log.error(f'MQTT connection failed: {e}')
        return False


# ---------------------------------------------------------------------------
# TCP server — SmartThings Edge driver connects here
# ---------------------------------------------------------------------------

class ClientHandler(socketserver.BaseRequestHandler):
    def handle(self):
        ip = self.client_address[0]
        log.info(f'Edge driver connected from {ip}')
        with clients_lock:
            clients.add(self.request)
        try:
            while True:
                data = self.request.recv(1024)
                if not data:
                    break
        except Exception:
            pass
        finally:
            with clients_lock:
                clients.discard(self.request)
            log.info(f'Edge driver disconnected: {ip}')


class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads      = True


def broadcast_to_clients(data: bytes):
    line = data if data.endswith(b'\n') else data + b'\n'
    with clients_lock:
        dead = set()
        for sock in clients:
            try:
                sock.sendall(line)
            except Exception as e:
                log.warning(f'Client send failed: {e}')
                dead.add(sock)
        clients.difference_update(dead)


# ---------------------------------------------------------------------------
# mDNS advertisement
# ---------------------------------------------------------------------------

def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(('8.8.8.8', 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return '127.0.0.1'


def advertise_mdns(port: int, mdns_ip: str = None) -> object:
    if not HAS_ZEROCONF:
        log.warning(
            'zeroconf not installed — mDNS advertisement disabled. '
            'Install with: pip install zeroconf'
        )
        return None
    local_ip = mdns_ip if mdns_ip else get_local_ip()
    log.info(f'Advertising mDNS: {MDNS_SERVICE_TYPE} at {local_ip}:{port}')
    info = ServiceInfo(
        type_      = MDNS_SERVICE_TYPE,
        name       = MDNS_SERVICE_NAME,
        addresses  = [socket.inet_aton(local_ip)],
        port       = port,
        server     = MDNS_HOST_NAME,
        properties = {'version': '1'},
    )
    zc = Zeroconf()
    zc.register_service(info)
    return zc


# ---------------------------------------------------------------------------
# Tempest UDP listener
# ---------------------------------------------------------------------------

def listen_for_tempest():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(('', TEMPEST_UDP_PORT))
    log.info(f'Listening for Tempest UDP on port {TEMPEST_UDP_PORT}')

    while True:
        try:
            data, addr = sock.recvfrom(4096)
            msg = json.loads(data)
            msg_type = msg.get('type', '')

            if msg_type in FORWARD_TYPES:
                with clients_lock:
                    n = len(clients)
                log.debug(f'← {msg_type:<20s} from {addr[0]}  →  {n} ST driver(s)')
                broadcast_to_clients(data)
                if mqtt_client:
                    mqtt_publish_obs(msg)
            else:
                log.debug(f'Skipped: {msg_type}')

        except json.JSONDecodeError:
            log.warning('Non-JSON UDP packet')
        except Exception as e:
            log.error(f'Tempest listener error: {e}')
            time.sleep(1)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description='Tempest → SmartThings Edge + MQTT bridge',
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # Network / mDNS
    parser.add_argument('--port', type=int, default=0,
                        help='TCP port for ST Edge driver connections (0=OS-assigned)')
    parser.add_argument('--mdns-ip', default=None, metavar='IP',
                        help='IP to advertise via mDNS (default: auto-detected)')

    # MQTT
    mqtt_group = parser.add_argument_group('MQTT (all optional)')
    mqtt_group.add_argument('--mqtt-host', default=None, metavar='HOST',
                            help='MQTT broker hostname or IP')
    mqtt_group.add_argument('--mqtt-port', type=int, default=1883, metavar='PORT',
                            help='MQTT broker port')
    mqtt_group.add_argument('--mqtt-user', default=None, metavar='USER',
                            help='MQTT username')
    mqtt_group.add_argument('--mqtt-password', default=None, metavar='PASSWORD',
                            help='MQTT password')
    mqtt_group.add_argument('--mqtt-topic-prefix', default='tempest', metavar='PREFIX',
                            help='Root topic prefix for all published messages')
    mqtt_group.add_argument('--mqtt-tls', action='store_true',
                            help='Enable TLS for MQTT connection')
    mqtt_group.add_argument('--ha-discovery', action='store_true',
                            help='Publish Home Assistant MQTT auto-discovery config on connect')

    # Logging
    parser.add_argument(
        '--log-level', default='INFO', metavar='LEVEL',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
        help='Logging level',
    )

    args = parser.parse_args()
    logging.getLogger().setLevel(getattr(logging, args.log_level))
    log.info(f'Log level: {args.log_level}')

    # Connect to MQTT if requested
    if args.mqtt_host:
        setup_mqtt(args)
    else:
        log.info('MQTT disabled (no --mqtt-host specified)')

    # Start TCP server for ST Edge driver
    server = ThreadedTCPServer(('', args.port), ClientHandler)
    actual_port = server.server_address[1]
    log.info(f'TCP server listening on port {actual_port}')
    threading.Thread(target=server.serve_forever, daemon=True).start()

    # Advertise via mDNS
    zc = advertise_mdns(actual_port, mdns_ip=args.mdns_ip)

    try:
        listen_for_tempest()
    except KeyboardInterrupt:
        log.info('Shutting down...')
    finally:
        if mqtt_client:
            mqtt_client.publish(f'{mqtt_prefix}/status', 'offline', retain=True)
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        if zc:
            zc.close()
        server.shutdown()


if __name__ == '__main__':
    main()
