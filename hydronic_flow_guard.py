"""Hydronic per-zone flow-fault guard for Black Diamond Lodge.

Detects a radiant zone that is *calling for cooling* but getting no
circulation (closed/seized balancing valve, airlock, dead pump). The
signature, validated against real data, is unambiguous:

  while the zone is running, its RETURN temperature does NOT converge
  toward the (cold) common RADIANT SUPPLY -- it stays warm / drifts up
  toward mechanical-room ambient because the loop is a stagnant dead-leg.

A healthy zone flushes cold: return within a few degC of supply. The ski
room sat ~8-9 degC above supply during its own demand while every working
zone stayed <3.7 degC. A 5 degC threshold separates them with margin.

IMPORTANT nuances baked in:
  * The return probe is on a SHARED manifold -- when the zone is IDLE its
    reading is dominated by neighbouring zones conducting through the pipes,
    so we ONLY evaluate during the zone's *own* sustained demand.
  * We require the radiant supply to actually be cold (cooling really being
    produced) before judging -- otherwise there is nothing to flush and the
    test is inconclusive.
  * Cooling-season detector only (supply cold). Heating flips the sign;
    a winter rule is future work.

Read-only: NO actuation. Publishes a `problem` binary_sensor per zone via
MQTT discovery (long-term visible in HA) and optionally raises a persistent
notification on the rising edge.
"""

import json
import os
from collections import deque
from datetime import datetime, timedelta

import appdaemon.plugins.hass.hassapi as hass

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None

try:
    import paho.mqtt.client as mqtt
except ImportError:  # MQTT optional; detection/logging still runs.
    mqtt = None


def _median(xs):
    s = sorted(xs)
    n = len(s)
    if n == 0:
        return None
    mid = n // 2
    if n % 2:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


class HydronicFlowGuard(hass.Hass):

    # -------------------------------------------------------------- setup ---
    def initialize(self):
        tzname = self.args.get("timezone", "America/Vancouver")
        self.tz = ZoneInfo(tzname) if ZoneInfo else None

        # Per-zone config: climate entity + its thermux RETURN sensor.
        # floor_entity is optional corroboration (not required for the verdict).
        self.zones = self.args.get("zones") or []
        self.supply_entity = self.args.get(
            "radiant_supply_entity", "sensor.thermux_radiant_supply")

        self.interval_s = int(self.args.get("interval_s", 60))
        self.min_demand_min = float(self.args.get("min_demand_min", 45))
        self.grace_min = float(self.args.get("demand_grace_min", 6))
        self.eval_window_min = float(self.args.get("eval_window_min", 20))
        self.supply_cold_max = float(self.args.get("supply_cold_max_c", 15.0))
        self.delta_fault_c = float(self.args.get("delta_fault_c", 5.0))
        self.delta_clear_c = float(self.args.get("delta_clear_c", 4.0))
        self.min_samples = int(self.args.get("min_eval_samples", 8))

        self.notify_enabled = bool(self.args.get("notify_enabled", True))
        self.notify_service = str(
            self.args.get("notify_service", "persistent_notification"))

        # Per-zone runtime state.
        self._st = {}
        for z in self.zones:
            self._st[z["zone"]] = {
                "demand_start": None,
                "last_demand_ts": None,
                "buf": deque(),  # (dt, ret, sup)
                "fault": False,
                "last_delta": None,
                "last_sup": None,
                "last_ret": None,
                "run_min": 0.0,
                "verdict": "idle",
            }

        # --- MQTT (HA discovery) ---------------------------------------------
        self.mqtt_enabled = bool(self.args.get("mqtt_enabled", False))
        self.mqtt_host = str(self.args.get("mqtt_host", ""))
        self.mqtt_port = int(self.args.get("mqtt_port", 1883))
        self.mqtt_user = self.args.get("mqtt_username")
        self.mqtt_pass = self.args.get("mqtt_password")
        self.mqtt_prefix = str(
            self.args.get("mqtt_discovery_prefix", "homeassistant"))
        self.mqtt_base = "hydronic_flow_guard"
        self.mqtt_avail = self.mqtt_base + "/availability"
        self._mqtt = None
        if self.mqtt_enabled:
            self._mqtt_init()

        self.run_every(self._tick,
                       self._now() + timedelta(seconds=15),
                       self.interval_s)
        self.log("HydronicFlowGuard: %d zones, eval after %.0f min demand, "
                 "fault if return-supply >= %.1f C (supply <= %.1f C)."
                 % (len(self.zones), self.min_demand_min,
                    self.delta_fault_c, self.supply_cold_max))

    def _now(self):
        return datetime.now(self.tz) if self.tz else datetime.now()

    @staticmethod
    def _as_float(v):
        try:
            f = float(v)
            if f != f or f in (float("inf"), float("-inf")):
                return None
            return f
        except (TypeError, ValueError):
            return None

    # --------------------------------------------------------- main loop ----
    def _tick(self, kwargs):
        now = self._now()
        sup = self._as_float(self.get_state(self.supply_entity))
        for z in self.zones:
            try:
                self._eval_zone(now, z, sup)
            except Exception as exc:  # noqa: BLE001
                self.log("flow-guard eval failed for %s: %s"
                         % (z.get("zone"), exc), level="ERROR")

    def _eval_zone(self, now, zcfg, sup):
        name = zcfg["zone"]
        st = self._st[name]
        climate = zcfg["climate"]
        ret = self._as_float(self.get_state(zcfg["return_entity"]))

        act = self.get_state(climate, attribute="hvac_action")
        cooling = (act == "cooling")

        if ret is not None and sup is not None:
            st["buf"].append((now, ret, sup))
        cutoff = now - timedelta(minutes=self.eval_window_min)
        while st["buf"] and st["buf"][0][0] < cutoff:
            st["buf"].popleft()
        st["last_sup"] = sup
        st["last_ret"] = ret

        # Track sustained-demand start with a short grace for 1-cycle blips.
        if cooling:
            if st["demand_start"] is None:
                st["demand_start"] = now
            st["last_demand_ts"] = now
        else:
            if (st["last_demand_ts"] is None
                    or (now - st["last_demand_ts"]).total_seconds()
                    > self.grace_min * 60):
                st["demand_start"] = None

        run_min = 0.0
        if st["demand_start"] is not None:
            run_min = (now - st["demand_start"]).total_seconds() / 60.0
        st["run_min"] = run_min

        # Only judge during the zone's OWN sustained demand.
        if not (cooling and run_min >= self.min_demand_min):
            st["verdict"] = "warming-up" if cooling else "idle"
            self._publish_zone(name)
            return

        window = list(st["buf"])
        if len(window) < self.min_samples:
            st["verdict"] = "insufficient-data"
            self._publish_zone(name)
            return

        sup_med = _median([s for (_t, _r, s) in window])
        delta_med = _median([r - s for (_t, r, s) in window])
        st["last_delta"] = delta_med

        if sup_med is None or sup_med > self.supply_cold_max:
            # No cooling actually available -> nothing to flush, can't judge.
            st["verdict"] = "inconclusive-supply-warm"
            self._publish_zone(name)
            return

        prev = st["fault"]
        if delta_med >= self.delta_fault_c:
            st["fault"] = True
            st["verdict"] = "FAULT-no-flow"
        elif delta_med <= self.delta_clear_c:
            st["fault"] = False
            st["verdict"] = "ok-flowing"
        # else: in the hysteresis band -> hold previous fault state.

        if st["fault"] and not prev:
            self._notify_fault(name, delta_med, sup_med, run_min)
        elif prev and not st["fault"]:
            self._notify_clear(name)

        self._publish_zone(name)

    # ------------------------------------------------------- notifications --
    def _notify_fault(self, name, delta, sup, run_min):
        pretty = name.replace("_", " ").title()
        msg = ("%s has been calling for cooling %.0f min but its return is "
               "%.1f C above the radiant supply (%.1f C) -- no circulation. "
               "Check the zone pump (deadhead), balancing/isolation valve, "
               "and for an airlock." % (pretty, run_min, delta, sup))
        self.log("FLOW FAULT: " + msg, level="WARNING")
        if not self.notify_enabled:
            return
        try:
            self.call_service(self.notify_service + "/create",
                              title="Hydronic flow fault: %s" % pretty,
                              message=msg,
                              notification_id="flow_fault_%s" % name)
        except Exception as exc:  # noqa: BLE001
            self.log("notify failed: %s" % exc, level="WARNING")

    def _notify_clear(self, name):
        self.log("FLOW OK: %s recovered (return now converging to supply)."
                 % name)
        if not self.notify_enabled:
            return
        try:
            self.call_service("persistent_notification/dismiss",
                              notification_id="flow_fault_%s" % name)
        except Exception as exc:  # noqa: BLE001
            self.log("notify dismiss failed: %s" % exc, level="WARNING")

    # --------------------------------------------------------------- MQTT ---
    def _mqtt_init(self):
        if mqtt is None:
            self.log("mqtt_enabled but paho-mqtt not installed - skipping.",
                     level="ERROR")
            self.mqtt_enabled = False
            return
        if not self.mqtt_host:
            self.log("mqtt_enabled but no mqtt_host - skipping.", level="ERROR")
            self.mqtt_enabled = False
            return
        try:
            client = mqtt.Client(client_id="hydronic-flow-guard")
            if self.mqtt_user:
                client.username_pw_set(self.mqtt_user, self.mqtt_pass)
            client.will_set(self.mqtt_avail, "offline", qos=1, retain=True)
            client.on_connect = self._mqtt_on_connect
            self._mqtt = client
            client.connect(self.mqtt_host, self.mqtt_port, keepalive=60)
            client.loop_start()
            self.log("MQTT: connecting to %s:%d" % (self.mqtt_host,
                                                    self.mqtt_port))
        except Exception as exc:  # noqa: BLE001
            self.log("MQTT init failed: %s" % exc, level="ERROR")
            self.mqtt_enabled = False

    def _mqtt_device(self):
        return {
            "identifiers": ["hydronic_flow_guard"],
            "name": "Hydronic Flow Guard",
            "manufacturer": "hvac_metrics",
            "model": "per-zone radiant flow-fault detector",
        }

    def _mqtt_on_connect(self, client, userdata, flags, rc):
        if rc != 0:
            self.log("MQTT connect failed rc=%s" % rc, level="ERROR")
            return
        dev = self._mqtt_device()
        for z in self.zones:
            name = z["zone"]
            pretty = name.replace("_", " ").title()
            cfg = {
                "name": "%s Flow Fault" % pretty,
                "unique_id": "hydronic_flow_fault_%s" % name,
                "state_topic": "%s/%s/state" % (self.mqtt_base, name),
                "json_attributes_topic": "%s/%s/attr" % (self.mqtt_base, name),
                "payload_on": "ON",
                "payload_off": "OFF",
                "device_class": "problem",
                "availability_topic": self.mqtt_avail,
                "device": dev,
            }
            topic = "%s/binary_sensor/%s/%s/config" % (
                self.mqtt_prefix, self.mqtt_base, name)
            client.publish(topic, json.dumps(cfg), qos=1, retain=True)
        client.publish(self.mqtt_avail, "online", qos=1, retain=True)
        self.log("MQTT connected; discovery published for %d zones."
                 % len(self.zones))
        for z in self.zones:
            self._publish_zone(z["zone"])

    def _publish_zone(self, name):
        if not (self.mqtt_enabled and self._mqtt):
            return
        st = self._st[name]
        state = "ON" if st["fault"] else "OFF"
        attr = {
            "verdict": st["verdict"],
            "return_c": st["last_ret"],
            "radiant_supply_c": st["last_sup"],
            "return_minus_supply_c": (round(st["last_delta"], 2)
                                      if st["last_delta"] is not None else None),
            "demand_run_min": round(st["run_min"], 1),
            "fault_threshold_c": self.delta_fault_c,
        }
        try:
            self._mqtt.publish("%s/%s/state" % (self.mqtt_base, name),
                               state, qos=0, retain=True)
            self._mqtt.publish("%s/%s/attr" % (self.mqtt_base, name),
                               json.dumps(attr), qos=0, retain=True)
        except Exception as exc:  # noqa: BLE001
            self.log("MQTT publish failed: %s" % exc, level="WARNING")

    def terminate(self):
        if self._mqtt:
            try:
                self._mqtt.publish(self.mqtt_avail, "offline",
                                   qos=1, retain=True)
                self._mqtt.loop_stop()
                self._mqtt.disconnect()
            except Exception:  # noqa: BLE001
                pass
