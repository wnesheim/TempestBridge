-- Weatherflow Tempest Edge Driver
--
-- Architecture:
--   1. bridge.py runs on a LAN machine, listens on UDP 50222 for Tempest
--      broadcasts, and advertises itself via mDNS as _tempest._tcp
--   2. This driver uses st.mdns to discover the bridge on the LAN
--   3. Driver opens a persistent TCP connection to the bridge
--   4. Bridge streams newline-delimited Tempest JSON to the driver
--   5. Driver parses messages and updates ST capabilities

local Driver       = require('st.driver')
local capabilities = require('st.capabilities')
local log          = require('log')
local cosock       = require('cosock')
local socket       = require('cosock').socket
local json         = require('st.json')
local mdns         = require('st.mdns')
local net_utils    = require('st.net_utils')

-- ---------------------------------------------------------------------------
-- Constants
-- ---------------------------------------------------------------------------
local DEVICE_NAME     = 'Weatherflow Tempest'
local PROFILE_NAME    = 'tempest'
local DEVICE_ID       = 'weatherflow-tempest-1'
local MDNS_SERVICE    = '_tempest._tcp'
local MDNS_DOMAIN     = 'local'
local RECONNECT_DELAY = 10
local DISCOVER_DELAY  = 15

-- ---------------------------------------------------------------------------
-- Helpers
-- ---------------------------------------------------------------------------

local function round(v, n)
  if not v then return nil end
  local f = 10 ^ (n or 1)
  return math.floor(v * f + 0.5) / f
end

-- ---------------------------------------------------------------------------
-- Capability update helpers
-- Attribute names verified against live ST capability definitions.
-- Pattern: capabilities.<capabilityId>.<attributeName>({value=..., unit=...})
-- ---------------------------------------------------------------------------

local function update_temperature(device, temp_c)
  -- temperatureMeasurement.temperature  (unit: "F"|"C", required)
  if temp_c == nil then return end
  device:emit_event(capabilities.temperatureMeasurement.temperature({
    value = round(temp_c, 1),
    unit  = 'C'
  }))
end

local function update_humidity(device, rh)
  -- relativeHumidityMeasurement.humidity  (unit: "%" optional)
  if rh == nil then return end
  device:emit_event(capabilities.relativeHumidityMeasurement.humidity({
    value = round(rh, 0),
    unit  = '%'
  }))
end

local function update_illuminance(device, lux)
  -- illuminanceMeasurement.illuminance  (unit: "lux" optional)
  if lux == nil then return end
  device:emit_event(capabilities.illuminanceMeasurement.illuminance({
    value = math.floor(lux + 0.5),
    unit  = 'lux'
  }))
end

local function update_uv(device, uvi)
  -- ultravioletIndex.ultravioletIndex  (no unit, integer 0-255)
  if uvi == nil then return end
  device:emit_event(capabilities.ultravioletIndex.ultravioletIndex({
    value = round(uvi, 1)
  }))
end

local function update_pressure(device, mb)
  -- atmosphericPressureMeasurement.atmosphericPressure
  -- unit enum: "kPa"|"hPa"|"bar"|"mbar"|"mmHg"|"inHg"|"atm"|"psi"
  if mb == nil then return end
  local inhg = round(mb * 0.02953, 2)
  device:emit_event(capabilities.atmosphericPressureMeasurement.atmosphericPressure({
    value = inhg,
    unit  = 'inHg'
  }))
  log.info(string.format('Pressure: %.2f inHg (%.1f mbar)', inhg, mb))
end

local function update_rain(device, rain_mm_per_min)
  -- waterSensor.water  (enum: "dry"|"wet")
  if rain_mm_per_min == nil then return end
  device:emit_event(capabilities.waterSensor.water({
    value = rain_mm_per_min > 0 and 'wet' or 'dry'
  }))
  log.info(string.format('Rain rate: %.2f mm/min', rain_mm_per_min))
end

-- ---------------------------------------------------------------------------
-- Message parsers
-- obs_st array layout (1-based):
--  [1] time  [2] wind_lull  [3] wind_avg  [4] wind_gust  [5] wind_dir
--  [6] wind_interval  [7] pressure_mbar  [8] temp_c  [9] humidity
--  [10] lux  [11] uv  [12] solar_rad  [13] rain_acc_mm  [14] precip_type
--  [17] battery  [18] report_interval_min
-- ---------------------------------------------------------------------------

local function parse_obs_st(device, msg)
  local obs = msg.obs
  if not obs or not obs[1] then log.warn('obs_st: empty') return end
  local o = obs[1]
  log.info(string.format(
    'obs_st  temp=%.1f°C  hum=%.0f%%  pres=%.2f inHg  UV=%.1f  lux=%.0f  rain=%.2f mm',
    o[8]  or 0, o[9]  or 0, (o[7] or 0) * 0.02953,
    o[11] or 0, o[10] or 0, o[13] or 0))
  update_temperature(device, o[8])
  update_humidity(device, o[9])
  update_pressure(device, o[7])
  update_uv(device, o[11])
  update_illuminance(device, o[10])
  local interval = o[18] or 1
  update_rain(device, (interval > 0) and ((o[13] or 0) / interval) or 0)
end

local PARSERS = {
  obs_st = parse_obs_st,
}
-- ---------------------------------------------------------------------------
-- mDNS discovery
-- ---------------------------------------------------------------------------

local function discover_bridge()
  log.info(string.format('mDNS: searching for %s.%s ...', MDNS_SERVICE, MDNS_DOMAIN))
  local responses, err = mdns.discover(MDNS_SERVICE, MDNS_DOMAIN)
  if not responses or not responses.found then
    return nil, (err or 'no mDNS response')
  end
  for _, found in ipairs(responses.found) do
    local hi = found.host_info
    if hi and hi.address and net_utils.validate_ipv4_string(hi.address) then
      log.info(string.format('mDNS: found bridge at %s:%d', hi.address, hi.port))
      return hi.address, hi.port
    end
  end
  return nil, 'no IPv4 bridge in mDNS response'
end

-- ---------------------------------------------------------------------------
-- Persistent TCP connection
-- ---------------------------------------------------------------------------

local function run_connection(driver, device, ip, port)
  log.info(string.format('Connecting to bridge at %s:%d ...', ip, port))
  local tcp = socket.tcp()
  tcp:settimeout(10)
  local ok, err = tcp:connect(ip, port)
  if not ok then
    tcp:close()
    return false, ('connect failed: ' .. tostring(err))
  end
  log.info('Connected — streaming Tempest data')
  device:online()
  tcp:settimeout(120)

  while true do
    local line, recv_err = tcp:receive('*l')
    if not line then
      tcp:close()
      return false, ('receive error: ' .. tostring(recv_err))
    end
    if line ~= '' then
      local parse_ok, msg = pcall(json.decode, line)
      if parse_ok and msg and msg.type then
        local parser = PARSERS[msg.type]
        if parser then
          parser(device, msg)
        else
          log.debug('Ignored: ' .. msg.type)
        end
      else
        log.warn('Bad JSON: ' .. line:sub(1, 80))
      end
    end
  end
end

-- ---------------------------------------------------------------------------
-- Main driver loop
-- ---------------------------------------------------------------------------

local function start_driver_loop(driver)
  cosock.spawn(function()
    while true do
      local devices = driver:get_devices()
      if #devices == 0 then
        log.info('No device yet — waiting for discovery...')
        socket.sleep(DISCOVER_DELAY)
      else
        local device = devices[1]
        local ip, port_or_err = discover_bridge()
        if not ip then
          log.warn('mDNS failed: ' .. tostring(port_or_err)
                   .. ' — retry in ' .. DISCOVER_DELAY .. 's')
          device:offline()
          socket.sleep(DISCOVER_DELAY)
        else
          local _, conn_err = run_connection(driver, device, ip, port_or_err)
          log.warn('Connection lost: ' .. tostring(conn_err)
                   .. ' — reconnect in ' .. RECONNECT_DELAY .. 's')
          device:offline()
          socket.sleep(RECONNECT_DELAY)
        end
      end
    end
  end, 'tempest-driver-loop')
end

-- ---------------------------------------------------------------------------
-- Lifecycle
-- ---------------------------------------------------------------------------

local function device_init(driver, device)
  log.info('device_init: ' .. device.label)
end

local function device_added(driver, device)
  log.info('device_added: ' .. device.label)
end

local function device_removed(driver, device)
  log.info('device_removed: ' .. device.label)
end

local function discovery_handler(driver, _, should_continue)
  log.info('discovery_handler called')
  if #driver:get_devices() > 0 then
    log.info('Device already exists')
    return
  end
  local ok, err = pcall(function()
    driver:try_create_device({
      type                  = 'LAN',
      device_network_id     = DEVICE_ID,
      label                 = DEVICE_NAME,
      profile               = PROFILE_NAME,
      manufacturer          = 'Weatherflow',
      model                 = 'Tempest',
      vendor_provided_label = DEVICE_NAME,
    })
  end)
  if ok then
    log.info('Device created OK')
  else
    log.error('Device creation failed: ' .. tostring(err))
  end
end

-- ---------------------------------------------------------------------------
-- Driver
-- ---------------------------------------------------------------------------

local tempest_driver = Driver('weatherflow-tempest', {
  discovery          = discovery_handler,
  lifecycle_handlers = {
    init    = device_init,
    added   = device_added,
    removed = device_removed,
  },
  capability_handlers = {},
})

log.info('Weatherflow Tempest Edge Driver starting...')
start_driver_loop(tempest_driver)
tempest_driver:run()
