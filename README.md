# appdaemon-hydronic-flow-guard

Per-zone hydronic flow-fault guard for Black Diamond Lodge (Sun Peaks). It
detects a radiant zone that is calling for cooling but getting no circulation
(closed or seized balancing valve, airlock, dead pump): during the zone's own
sustained demand, with the radiant supply actually cold, a healthy zone's return
converges toward supply, and a stagnant one stays warm. Cooling season only.

Read-only: no actuation. It publishes a `problem` binary_sensor per zone via MQTT
discovery and can raise a persistent notification on the rising edge.

- Config: `hydronic_flow_guard.yaml` (MQTT password via `!secret arctic_mqtt_password`)
- Optional dependency: `paho-mqtt`
- Logging: `log: arctic_logger_log`, reusing the rotating log target that
  `appdaemon-arctic-logger` installs into `appdaemon.yaml`. That app must stay
  installed (even if disabled) or this app loses its log target.

Installed on appdaemon.bdl under `~/docker/appdaemon/conf/apps/hydronic_flow_guard/`
