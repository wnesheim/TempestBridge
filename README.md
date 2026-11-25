# Weatherflow Tempest — SmartThings Edge Driver + Bridge

Integrates the [Weatherflow Tempest](https://weatherflow.com/tempest-weather-system/) weather station with SmartThings, with optional MQTT publishing and Home Assistant auto-discovery.

## Architecture

The Tempest hub broadcasts weather observations over UDP on port 50222. SmartThings Edge drivers run in a sandboxed environment on the hub and cannot bind to arbitrary UDP ports, so a small bridge process running on your LAN receives the UDP broadcasts and forwards the data to the Edge driver over a persistent TCP connection.

```
Tempest Hub
    │  UDP broadcast :50222
    ▼
bridge.py  (runs on any always-on LAN machine)
    ├── Advertises itself via mDNS as _tempest._tcp
    ├── Streams obs_st JSON to connected Edge drivers over TCP
    └── Publishes decoded observations to MQTT (optional)
                    │
          mDNS discovery + persistent TCP
                    │
         SmartThings Hub (Edge driver)
                    │
         SmartThings app tiles
```

---

## Repository structure

```
tempest-edge-driver/
├── config.yaml                 SmartThings driver package manifest
├── profiles/
│   └── tempest.yaml            SmartThings device capability profile
├── src/
│   └── init.lua                Edge driver (Lua) — runs on the ST hub
├── bridge.py                   Bridge process (Python) — runs on your LAN
├── Dockerfile                  Docker image for the bridge
├── docker-compose.yml          Docker Compose deployment
└── tempest-bridge.service      systemd unit for non-Docker deployment
```

---

## SmartThings Edge Driver

### Capabilities displayed in the app

| Tile | Capability | Unit |
|---|---|---|
| Temperature | `temperatureMeasurement` | °C |
| Humidity | `relativeHumidityMeasurement` | % |
| Pressure | `atmosphericPressureMeasurement` | inHg |
| UV Index | `ultravioletIndex` | — |
| Illuminance | `illuminanceMeasurement` | lux |
| Rain | `waterSensor` | wet / dry |
| Wind | `panelachieve63661.windReport` (custom) | knots, degrees + compass point |

The wind tile shows the ~1-minute average wind from `obs_st`, e.g. *8.4 kn from WSW (250°)*. Gusts and `rapid_wind` messages are not used. Wind speed and direction can be used as routine conditions.

The custom capability must exist before packaging the driver. Its definition and presentation are in `capabilities/`:

```bash
cd capabilities
smartthings capabilities:create -i windReport.json
smartthings capabilities:presentation:create panelachieve63661.windReport --capability-version 1 -i windReport.presentation.json
```

### Prerequisites

- SmartThings hub running firmware **0.45+** (Edge driver support)
- [SmartThings CLI](https://github.com/SmartThingsCommunity/smartthings-cli) installed and logged in

### Installation

**1. Create a channel**

```bash
smartthings edge:channels:create
```

Note the channel ID returned.

**2. Package and upload the driver**

```bash
cd tempest-edge-driver
smartthings edge:drivers:package . --install
```

This builds the zip, uploads it, assigns it to your channel, and installs it on your hub in one step. You will be prompted to select your channel and hub.

**3. Run discovery in the SmartThings app**

Tap **+** → **Add device** → **Scan for nearby devices**. The driver will create a *Weatherflow Tempest* device automatically once it connects to the bridge.

**4. Stream driver logs**

```bash
smartthings edge:drivers:logcat --hub-address <HUB_IP>
```

### Bridge Address setting

The device's **Bridge Address** setting (default `auto`) can be set to the bridge's `IP:port`, e.g. `192.168.3.192:35051`. The driver then connects there directly and skips mDNS, which is the most reliable option when the bridge has a fixed IP and port (as in the Docker example below). Set it back to `auto` to use mDNS discovery. A change takes effect on the next reconnect.

If mDNS discovery fails, the driver also tries the last address it successfully connected to.

### How discovery works

The Edge driver uses `st.mdns` to discover the bridge on the LAN — no manual IP or port configuration is needed. Once it finds the bridge it opens a persistent TCP connection and streams `obs_st` observations. If the connection drops (bridge restart, network blip) the driver automatically rediscovers and reconnects after 10 seconds.

---

## Bridge (bridge.py)

The bridge is a Python 3.8+ script with no mandatory dependencies beyond the standard library. Optional features require `zeroconf` (mDNS) and `paho-mqtt` (MQTT).

### Requirements

```bash
pip install zeroconf paho-mqtt
```

### Usage

```
python3 bridge.py [options]

Core options:
  --port PORT           TCP port for ST Edge driver connections (default: OS-assigned)
  --mdns-ip IP          IP address to advertise via mDNS (default: auto-detected)
  --log-level LEVEL     DEBUG | INFO | WARNING | ERROR | CRITICAL (default: INFO)

MQTT options:
  --mqtt-host HOST      MQTT broker hostname or IP
  --mqtt-port PORT      MQTT broker port (default: 1883)
  --mqtt-user USER      MQTT username
  --mqtt-password PASS  MQTT password
  --mqtt-topic-prefix   Root topic prefix (default: tempest)
  --mqtt-tls            Enable TLS
  --ha-discovery        Publish Home Assistant MQTT auto-discovery configs
```

### Examples

```bash
# SmartThings only, auto-detect everything
python3 bridge.py

# Fixed port, specific mDNS interface
python3 bridge.py --port 5050 --mdns-ip 192.168.1.25

# With MQTT and Home Assistant discovery
python3 bridge.py \
  --mqtt-host 192.168.1.100 \
  --mqtt-user myuser \
  --mqtt-password mypassword \
  --mqtt-topic-prefix tempest \
  --ha-discovery
```

### mDNS advertisement

The bridge advertises itself as `_tempest._tcp.local.` via Zeroconf. The Edge driver on the SmartThings hub discovers it automatically — no static IPs or ports need to be configured on either side. If the bridge restarts and gets a new port, the driver will rediscover it via mDNS.

If your machine has multiple network interfaces, use `--mdns-ip` to specify which IP to advertise so the hub connects on the correct interface.

---

## MQTT

When `--mqtt-host` is specified, the bridge publishes each decoded `obs_st` observation to individual topics under the configured prefix. All topics are plain strings (not JSON), making them easy to consume from any MQTT client or automation platform.

### Topics

| Topic | Description | Unit |
|---|---|---|
| `<prefix>/status` | `online` / `offline` (retained, LWT) | — |
| `<prefix>/obs_st/raw` | Full raw JSON from Tempest | — |
| `<prefix>/obs_st/temperature_c` | Air temperature | °C |
| `<prefix>/obs_st/temperature_f` | Air temperature | °F |
| `<prefix>/obs_st/humidity` | Relative humidity | % |
| `<prefix>/obs_st/pressure_mbar` | Station pressure | mbar |
| `<prefix>/obs_st/pressure_inhg` | Station pressure | inHg |
| `<prefix>/obs_st/illuminance` | Illuminance | lux |
| `<prefix>/obs_st/uv_index` | UV index | — |
| `<prefix>/obs_st/wind_speed_ms` | Wind speed | m/s |
| `<prefix>/obs_st/wind_speed_kn` | Wind speed | knots |
| `<prefix>/obs_st/wind_speed_mph` | Wind speed | mph |
| `<prefix>/obs_st/wind_speed_kmh` | Wind speed | km/h |
| `<prefix>/obs_st/wind_direction` | Wind direction | degrees |
| `<prefix>/obs_st/wind_cardinal` | Wind direction | N, NNE, NE… |
| `<prefix>/obs_st/rain_rate_mmpm` | Rain rate | mm/min |
| `<prefix>/obs_st/rain_accum_mm` | Daily rain accumulation | mm |
| `<prefix>/obs_st/battery` | Tempest battery | V |

### Home Assistant auto-discovery

Add `--ha-discovery` to enable MQTT auto-discovery. On each broker connection the bridge publishes retained discovery configs to `homeassistant/sensor/tempest/<id>/config`. Home Assistant picks these up automatically — no `configuration.yaml` changes needed.

All sensors appear under a single **Weatherflow Tempest** device in HA (**Settings → Devices & Services → MQTT**). Sensors include proper `device_class`, `state_class`, and `unit_of_measurement` for correct display and long-term statistics.

Availability is linked to `<prefix>/status` — sensors show as *Unavailable* in HA if the bridge goes offline.

---

## Docker deployment

### Build

```bash
docker compose build
```

### docker-compose.yml

```yaml
services:
  tempest-bridge:
    build: .
    container_name: tempest-bridge
    restart: unless-stopped
    mac_address: 02:42:c0:a8:03:c0      # pin MAC so OVS/FDB rules survive rebuilds
    networks:
      dockernet:
        ipv4_address: 192.168.3.192     # pin IP so mDNS advertises consistently
    command:
      - --port
      - "5050"
      - --log-level
      - INFO
      - --mqtt-host
      - 192.168.3.100
      - --mqtt-topic-prefix
      - tempest
      - --ha-discovery

networks:
  dockernet:
    external: true
```

### Networking notes

**Host networking (`network_mode: host`)** is the simplest option on Linux — the bridge shares the host network stack so UDP broadcasts and mDNS multicast work without any special configuration:

```yaml
    network_mode: host
```

**macvlan networking** gives the container its own IP and MAC on your LAN, which is cleaner for permanent deployments. Several things are required for it to work correctly:

- The macvlan parent interface must carry traffic to the physical network. If your setup uses Open vSwitch, parent the Docker macvlan network to the host-side shim interface (e.g. `dnet-shim`) rather than an OVS internal port, otherwise container frames will not reach external hosts.
- Pin the container MAC with `mac_address:` at the service level (not inside the `networks` block) so static OVS FDB or ARP entries survive container rebuilds.
- Pin the IP with `ipv4_address:` so the mDNS advertisement is consistent across restarts.
- If external hosts receive connection refused rather than timeout when connecting to the container, the container's TCP stack is reachable but the port is wrong — check the bridge logs for the actual bound port.
- If external hosts time out, check OVS is forwarding unknown MACs. Add a static FDB entry if needed:

```bash
ovs-appctl fdb/add <bridge> <port> <vlan> <container-mac>
```

**macvlan network setup script example:**

```bash
ovs-vsctl add-br ovs_vlan3 ovs_eth0 3
ip link add dnet-shim link ovs_vlan3 type macvlan mode bridge
ip addr add 192.168.3.223/24 brd 192.168.3.255 dev dnet-shim
ip link set dnet-shim up
ip route add 192.168.3.192/27 dev dnet-shim

docker network create -d macvlan -o parent=dnet-shim \
  --subnet 192.168.3.0/24 \
  --gateway 192.168.3.1 \
  --ip-range 192.168.3.192/27 \
  --aux-address host=192.168.3.223 \
  dockernet
```

### View logs

```bash
docker logs -f tempest-bridge
```

---

## systemd deployment (non-Docker)

Copy `bridge.py` to `/opt/tempest-bridge/` and install the service:

```bash
sudo cp bridge.py /opt/tempest-bridge/
sudo cp tempest-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now tempest-bridge
```

Edit `/etc/systemd/system/tempest-bridge.service` to add arguments to the `ExecStart` line:

```ini
ExecStart=/usr/bin/python3 /opt/tempest-bridge/bridge.py \
  --port 5050 \
  --mqtt-host 192.168.1.100 \
  --ha-discovery
```

---

## Troubleshooting

### Edge driver

| Symptom | Check |
|---|---|
| No device created after discovery | Watch logcat — driver must find the bridge via mDNS before creating the device. Ensure the bridge is running first. |
| Device created but shows offline | Driver can't reach the bridge. Check mDNS is propagating to the hub's subnet. |
| `mDNS failed` in logcat | Bridge not running, or mDNS multicast not reaching the hub (VLAN separation). |
| Data stops updating | Bridge connection dropped. Driver will reconnect automatically — check bridge logs. |

### Bridge

| Symptom | Check |
|---|---|
| `0 driver(s)` on every obs_st | Edge driver hasn't connected yet. Check logcat on the hub. |
| MQTT not connecting | Verify broker IP/port with `mosquitto_pub` from the same host. |
| HA sensors not appearing | Ensure `--ha-discovery` is set and HA MQTT integration is configured. |
| Wrong IP advertised via mDNS | Use `--mdns-ip` to specify the correct interface IP explicitly. |

---

## Tempest UDP message types

The Tempest hub broadcasts several message types. The bridge only forwards `obs_st` (full observations, ~60s interval). Others are silently dropped.

| Type | Interval | Contents |
|---|---|---|
| `obs_st` | ~60s | Full observation: temp, humidity, pressure, wind, rain, UV, lux, battery |
| `rapid_wind` | ~3s | Wind speed and direction only |
| `evt_precip` | On event | Precipitation start |
| `evt_strike` | On event | Lightning strike distance and energy |
| `device_status` | ~60s | Battery, firmware, RSSI |
| `hub_status` | ~60s | Hub uptime, radio stats |

---

## License

MIT — use freely, no warranty.
