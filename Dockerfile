# Weatherflow Tempest → SmartThings Edge + MQTT Bridge
# -----------------------------------------------
# Build:
#   docker build -t tempest-bridge .
#
# Run (SmartThings only):
#   docker run -d --name tempest-bridge \
#     --network host \
#     tempest-bridge
#
# Run (SmartThings + MQTT):
#   docker run -d --name tempest-bridge \
#     --network host \
#     tempest-bridge \
#     --mqtt-host 192.168.3.193 \
#     --mqtt-topic-prefix tempest \
#     --log-level INFO
#
# NOTE: --network host is required on Linux for UDP broadcast reception
# and mDNS multicast. On macOS/Windows run bridge.py directly.

FROM python:3.12-slim

RUN pip install --no-cache-dir zeroconf paho-mqtt

WORKDIR /app
COPY bridge.py .

EXPOSE 50222/udp

ENTRYPOINT ["python3", "-u", "bridge.py"]
CMD ["--log-level", "INFO"]
