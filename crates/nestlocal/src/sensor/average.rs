//! Local-only averaging of explicitly chosen physical KR1 inputs.
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cloud::json::Fields;
use crate::fields;
use crate::thermostat::bridge::Bridge;

/// Persist intent, never a sample: every process must collect fresh native inputs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Config {
    pub members: Vec<String>,
    pub enabled: bool,
}

impl Bridge {
    pub fn average_config(&self) -> Config {
        self.store.get(&format!("rcs_settings.{}", self.serial)).and_then(|o| o.local_average).unwrap_or_default()
    }

    fn average_members_valid(&self, members: &[String]) -> Result<(), String> {
        if members.len() < 2 {
            return Err("average_members requires at least two distinct physical paired sensor IDs".into());
        }
        let menu = self.paired_menu();
        let external = self.sensor.get().map(|s| s.bucket.trim_start_matches("kryptonite."));
        for (i, id) in members.iter().enumerate() {
            if !nest_sensors::valid_id(id)
                || Some(id.as_str()) == external
                || members[..i].contains(id)
                || !menu.choices.iter().any(|c| c.id == *id && c.mode != 0 && c.mode != u8::MAX)
            {
                return Err(format!("average member {id:?} must be a distinct existing physical paired sensor ID"));
            }
        }
        Ok(())
    }

    fn average_mean(&self, config: &Config, now: i64) -> Option<f64> {
        if self.sensor.get().is_none() || self.average_members_valid(&config.members).is_err() {
            return None;
        }
        let mut mean = 0.0;
        for id in &config.members {
            let value = self.readings.temperature(&format!("kryptonite.{id}"), now)?;
            // The ordinary input has a finite supported range; do not average
            // malformed native data into an apparently plausible sample.
            if !value.is_finite() || !(super::RANGE.0..=super::RANGE.1).contains(&value) {
                return None;
            }
            mean += value / config.members.len() as f64;
        }
        mean.is_finite().then_some(mean)
    }

    pub(crate) fn average_state(&self, state: &mut Fields, now: i64) {
        let config = self.average_config();
        let temperature = config.enabled.then(|| self.average_mean(&config, now)).flatten();
        state.insert("average_members".into(), config.members.into());
        state.insert("average_enabled".into(), config.enabled.into());
        state.insert("average_temperature".into(), temperature.map_or(Value::Null, Value::from));
    }

    /// Called under average_control, never from a store/sensor state callback.
    fn average_fallback(&self) -> Result<(), String> {
        if let Some(sensor) = self.sensor.get() {
            sensor.expire();
        }
        self.store.update(&format!("rcs_settings.{}", self.serial), 0, 0, false, |_, o| {
            // Suppress reselection only while an enabled average is waiting
            // for fresh inputs. OFF must restore ordinary external input.
            o.backplate_selected = o.local_average.as_ref().is_some_and(|config| config.enabled);
            o.value.extend(fields! {
                "active_rcs_sensors" => Vec::<Value>::new(),
                "rcs_control_setting" => "OFF",
                "multiroom_active" => false,
                "thermostat_alert" => "OFF",
            });
            Ok(())
        })?;
        Ok(())
    }

    fn refresh_average_locked(&self, now: i64) -> Result<(), String> {
        let Some(sensor) = self.sensor.get() else {
            return Ok(());
        };
        let config = self.average_config();
        if !config.enabled {
            return Ok(());
        }
        let Some(mean) = self.average_mean(&config, now) else {
            return self.average_fallback();
        };
        // Refill the normal input even when the mean did not change. Native
        // readings, not incoming MQTT traffic, determine its freshness.
        sensor.set(mean)?;
        if !super::selected(&self.store, &self.serial, &sensor.bucket) {
            self.store.update(&format!("rcs_settings.{}", self.serial), 0, 0, false, |_, o| {
                o.backplate_selected = false;
                o.value.insert("active_rcs_sensors".into(), Vec::<Value>::new().into());
                Ok(())
            })?;
            sensor.select_when_ready(&self.store, &self.serial);
        }
        Ok(())
    }

    pub fn refresh_average(&self, now: i64) -> Result<(), String> {
        let _control = self.average_control.lock().unwrap();
        self.refresh_average_locked(now)
    }

    pub(crate) fn average_command(&self, name: &str, arg: &str, now: i64) -> Result<(), String> {
        let _control = self.average_control.lock().unwrap();
        let mut config = self.average_config();
        match name {
            "average_members" => {
                self.sensor.get().ok_or("local averaging requires existing -external-temperature support")?;
                config.members = serde_json::from_str::<Vec<String>>(arg)
                    .map_err(|_| "expected a JSON array of physical paired sensor IDs")?
                    .into_iter()
                    .map(|id| id.to_ascii_uppercase())
                    .collect();
                self.average_members_valid(&config.members)?;
            }
            "average_mode" => {
                config.enabled = crate::thermostat::commands::on_off(arg)?;
                if config.enabled {
                    self.sensor.get().ok_or("local averaging requires existing -external-temperature support")?;
                    self.average_members_valid(&config.members)?;
                }
            }
            _ => return Err("unknown averaging command".into()),
        }
        let was_enabled = self.average_config().enabled;
        self.store.update(&format!("rcs_settings.{}", self.serial), 0, 0, false, |_, o| {
            o.local_average = Some(config.clone());
            if was_enabled && !config.enabled {
                o.backplate_selected = false;
            }
            Ok(())
        })?;
        if was_enabled && !config.enabled && self.sensor.get().is_some() {
            self.average_fallback()?;
        }
        self.refresh_average_locked(now)
    }

    fn watch_average_selection(
        self: &Arc<Self>,
        now: impl Fn() -> i64 + Send + Sync + 'static,
        client_age: impl Fn() -> Option<Duration> + Send + Sync + 'static,
    ) {
        // Match keep_selected's startup classification: a new nlclient clears
        // its selection with OFF before it has heard its sensors. Only an
        // established client's OFF can be an explicit native backplate choice.
        let weak = Arc::downgrade(self);
        self.store.watch_device(move |before, object| {
            let Some(bridge) = weak.upgrade() else { return };
            if object.key != format!("rcs_settings.{}", bridge.serial) || !bridge.average_config().enabled {
                return;
            }
            let Some(sensor) = bridge.sensor.get() else { return };
            let active = object.value.get("active_rcs_sensors").and_then(Value::as_array)
                .and_then(|v| v.first()).and_then(Value::as_str);
            let physical = active.filter(|id| *id != sensor.bucket).and_then(|id| id.strip_prefix("kryptonite."));
            let backplate = active.is_none()
                && object.value.get("rcs_control_setting").and_then(Value::as_str) == Some("OFF")
                && before.get("active_rcs_sensors").and_then(Value::as_array)
                    .is_some_and(|ids| ids.iter().any(|id| id.as_str() == Some(sensor.bucket.as_str())))
                && sensor.source() == "external"
                && client_age().is_some_and(|age| age >= super::STARTUP)
                && bridge.average_mean(&bridge.average_config(), now()).is_some();
            if let Some(id) = physical.or(backplate.then_some("backplate")) {
                if let Err(e) = bridge.select_paired(id) {
                    crate::logf!("average: native selection: {e}");
                }
            }
        });
    }

    /// One bounded worker, independent of MQTT/integration sessions. It owns
    /// only a weak bridge reference across sleeps and stops when that drops.
    pub fn start_average(self: &Arc<Self>) {
        if self.average_runtime.set(()).is_err() {
            return;
        }
        if let Err(e) = self.refresh_average(chrono::Utc::now().timestamp()) {
            crate::logf!("average: {e}");
        }
        if self.sensor.get().is_none() {
            return;
        }
        let weak = Arc::downgrade(self);
        self.readings.on_change(move || {
            if let Some(bridge) = weak.upgrade() {
                if let Err(e) = bridge.refresh_average(chrono::Utc::now().timestamp()) {
                    crate::logf!("average: {e}");
                }
            }
        });
        self.watch_average_selection(
            || chrono::Utc::now().timestamp(),
            || super::socket::client_process().and_then(|(_, started)| super::socket::client_age(started)),
        );
        let weak = Arc::downgrade(self);
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(30));
            let Some(bridge) = weak.upgrade() else { return };
            if let Err(e) = bridge.refresh_average(chrono::Utc::now().timestamp()) {
                crate::logf!("average: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::store::Store;
    use crate::sensor::Sensor;
    use crate::thermostat::bridge::tests::{external_sensor, test_bridge};
    use serde_json::json;

    const IDS: [&str; 3] = ["18B4300000000001", "18B4300000000002", "18B4300000000003"];
    const NOW: i64 = 1_800_000_000;

    fn configured() -> (tempfile::TempDir, Arc<Bridge>, Arc<Sensor>) {
        let dir = tempfile::tempdir().unwrap();
        let b = test_bridge();
        let sensor = external_sensor(&b, dir.path());
        crate::sensor::paired::offer(&b, &[(IDS[0], "A"), (IDS[1], "B"), (IDS[2], "C")]);
        b.average_command("average_members", &json!(IDS).to_string(), NOW).unwrap();
        (dir, b, sensor)
    }

    fn sample(b: &Bridge, index: usize, at: i64, value: f64) {
        b.readings.insert(&format!("kryptonite.{}", IDS[index]), at, value);
    }

    fn fill(b: &Bridge, at: i64) {
        for (i, value) in [18.0, 21.0, 24.0].into_iter().enumerate() {
            sample(b, i, at, value);
        }
    }

    fn state(b: &Bridge, now: i64) -> Fields {
        let mut fields = Fields::new();
        b.average_state(&mut fields, now);
        fields
    }

    fn fallback(b: &Bridge, sensor: &Sensor, now: i64) {
        assert_eq!(sensor.reading(), None);
        assert!(!sensor.has_reading());
        assert!(sensor.due().is_none(), "withdraw the pending synthetic input, not only its display");
        let settings = b.store.get("rcs_settings.S").unwrap();
        assert_eq!(settings.value["active_rcs_sensors"], json!([]));
        assert_eq!(settings.value["rcs_control_setting"], "OFF");
        assert_eq!(state(b, now)["average_temperature"], Value::Null);
        assert_eq!(state(b, now)["average_enabled"], true, "fallback preserves intent");
    }

    #[test]
    fn average_three_native_members_drive_the_ordinary_input_and_unchanged_tick_refreshes_it() {
        let (_dir, b, sensor) = configured();
        fill(&b, NOW);
        assert_eq!(sensor.reading(), None, "membership alone never enables");
        assert!(!b.average_config().enabled);
        b.average_command("average_mode", "ON", NOW).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        assert!(super::super::selected(&b.store, "S", &sensor.bucket));
        assert_eq!(state(&b, NOW)["average_members"], json!(IDS));
        assert_eq!(state(&b, NOW)["average_temperature"], 21.0);
        assert!(sensor.due().is_some(), "the mean reaches the existing input, not only state");
        b.refresh_average(NOW + 30).unwrap();
        assert!(sensor.due().is_some(), "a tick refreshes unchanged input without an MQTT message");
        assert_eq!(sensor.reading(), Some(21.0));
    }

    #[test]
    fn average_invalid_eventlog_ingress_withdraws_input_and_rejects_out_of_order_replay() {
        use crate::nlclient::eventlog::Reader;
        let (_dir, b, sensor) = configured();
        // Use one clock origin; every input stays well inside the real
        // ingress freshness window without sleeps or a background worker.
        let now = chrono::Utc::now().timestamp();
        let line = |index: usize, at: i64, value: &str| {
            let time = chrono::DateTime::from_timestamp(at, 0).unwrap();
            format!("{} KR1Data \"kryptonite.{}\" {value}", time.format("%Y-%m-%dT%H:%M:%S"), IDS[index])
        };
        for (i, value) in ["18", "21", "24"].into_iter().enumerate() {
            b.readings.line(&line(i, now - 30, value));
        }
        let weak = Arc::downgrade(&b);
        b.readings.on_change(move || {
            if let Some(bridge) = weak.upgrade() {
                bridge.refresh_average(now).unwrap();
            }
        });
        b.average_command("average_mode", "ON", now).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        for (i, invalid) in ["NaN", "Infinity", "-Infinity", "not-a-temperature", ""].into_iter().enumerate() {
            let invalid_at = now - 20 + i as i64 * 2;
            b.readings.line(&line(2, invalid_at, invalid));
            fallback(&b, &sensor, now);
            // Invalid reports retain their timestamp even though temperature
            // access returns None; older valid data cannot revive the mean.
            b.readings.line(&line(2, invalid_at - 1, "24"));
            fallback(&b, &sensor, now);
            b.readings.line(&line(2, invalid_at + 1, "24"));
            assert_eq!(sensor.reading(), Some(21.0));
            // Older invalid data must not suppress a newer valid report.
            b.readings.line(&line(2, invalid_at, invalid));
            assert_eq!(sensor.reading(), Some(21.0));
        }
    }

    #[test]
    fn average_missing_stale_invalid_and_removed_members_fall_back_without_partial_means_and_recover() {
        let (_dir, b, sensor) = configured();
        sample(&b, 0, NOW, 18.0);
        sample(&b, 1, NOW, 21.0);
        b.average_command("average_mode", "ON", NOW).unwrap();
        fallback(&b, &sensor, NOW);
        fill(&b, NOW);
        b.refresh_average(NOW).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        // Two fresh members are insufficient at the exact native expiry.
        sample(&b, 0, NOW + 693, 18.0);
        sample(&b, 1, NOW + 693, 21.0);
        b.refresh_average(NOW + 693).unwrap();
        fallback(&b, &sensor, NOW + 693);
        for invalid in [f64::NAN, f64::INFINITY, 61.0] {
            sample(&b, 2, NOW + 693, invalid);
            b.refresh_average(NOW + 693).unwrap();
            fallback(&b, &sensor, NOW + 693);
        }
        fill(&b, NOW + 694);
        b.refresh_average(NOW + 694).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        crate::sensor::paired::offer(&b, &[(IDS[0], "A"), (IDS[1], "B")]);
        b.refresh_average(NOW + 694).unwrap();
        fallback(&b, &sensor, NOW + 694);
        crate::sensor::paired::offer(&b, &[(IDS[0], "A"), (IDS[1], "B"), (IDS[2], "C")]);
        b.refresh_average(NOW + 694).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        b.refresh_average(NOW + 1387).unwrap();
        fallback(&b, &sensor, NOW + 1387);
    }

    #[test]
    fn average_explicit_selection_wins_and_external_writes_cannot_override_intent() {
        let (_dir, b, sensor) = configured();
        fill(&b, NOW);
        b.average_command("average_mode", "ON", NOW).unwrap();
        assert!(b.apply("mqtt", "external_temperature", "30").unwrap_err().contains("cannot override"));
        assert_eq!(sensor.reading(), Some(21.0));
        b.apply("matter", "paired_sensor", IDS[1]).unwrap();
        assert!(!b.average_config().enabled);
        assert_eq!(sensor.reading(), None);
        b.refresh_average(NOW + 30).unwrap();
        assert_eq!(b.paired_menu().selected.as_deref(), Some(IDS[1]));
        b.average_command("average_mode", "ON", NOW).unwrap();
        b.apply("zigbee", "paired_sensor", "backplate").unwrap();
        b.refresh_average(NOW + 30).unwrap();
        assert!(!b.average_config().enabled);
        assert_eq!(b.paired_menu().selected.as_deref(), Some("backplate"));
        assert_eq!(sensor.reading(), None);
        // OFF explicitly transitions to ordinary external input again.
        b.average_command("average_mode", "ON", NOW).unwrap();
        b.apply("mqtt", "average_mode", "OFF").unwrap();
        b.apply("mqtt", "external_temperature", "23").unwrap();
        assert_eq!(sensor.reading(), Some(23.0));
        assert!(super::super::selected(&b.store, "S", &sensor.bucket));
    }

    #[test]
    fn average_native_explicit_choices_end_intent_but_fallback_echoes_do_not() {
        let (_dir, b, sensor) = configured();
        b.watch_average_selection(|| NOW, || Some(super::super::STARTUP));
        fill(&b, NOW);
        b.average_command("average_mode", "ON", NOW).unwrap();
        b.store.merge("rcs_settings.S", &fields! {
            "active_rcs_sensors" => [format!("kryptonite.{}", IDS[0])],
            "rcs_control_setting" => "OVERRIDE",
        }, 0, 0, true);
        assert!(!b.average_config().enabled);
        b.refresh_average(NOW).unwrap();
        assert_eq!(b.paired_menu().selected.as_deref(), Some(IDS[0]));
        assert_eq!(sensor.reading(), None);
        b.average_command("average_mode", "ON", NOW).unwrap();
        // Native OFF is an explicit choice only while fresh native inputs
        // and an emitted ordinary sample distinguish it from silence.
        assert!(sensor.due().is_some());
        b.store.merge("rcs_settings.S", &fields! {
            "active_rcs_sensors" => Vec::<Value>::new(),
            "rcs_control_setting" => "OFF",
        }, 0, 0, true);
        assert!(!b.average_config().enabled);
        assert_eq!(b.paired_menu().selected.as_deref(), Some("backplate"));
        b.average_command("average_mode", "ON", NOW).unwrap();
        b.refresh_average(NOW + 693).unwrap();
        b.store.merge("rcs_settings.S", &fields! {
            "active_rcs_sensors" => Vec::<Value>::new(),
            "rcs_control_setting" => "OFF",
            "thermostat_alert" => "ON",
        }, 0, 0, true);
        fallback(&b, &sensor, NOW + 693);
        fill(&b, NOW + 694);
        b.refresh_average(NOW + 694).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        let weak = Arc::downgrade(&b);
        drop(b);
        assert!(weak.upgrade().is_none(), "selection observers must not retain their bridge");
    }

    #[test]
    fn average_native_startup_off_preserves_intent_until_an_established_manual_choice() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let (_dir, b, sensor) = configured();
        let age = Arc::new(AtomicU64::new(0));
        let process_age = age.clone();
        b.watch_average_selection(|| NOW, move || Some(Duration::from_secs(process_age.load(Ordering::Relaxed))));
        fill(&b, NOW);
        b.average_command("average_mode", "ON", NOW).unwrap();
        assert!(sensor.due().is_some());
        let off = fields! {"active_rcs_sensors" => Vec::<Value>::new(), "rcs_control_setting" => "OFF"};
        b.store.merge("rcs_settings.S", &off, 0, 0, true);
        assert!(b.average_config().enabled, "startup OFF must not become a manual backplate choice");
        b.refresh_average(NOW).unwrap();
        assert!(super::super::selected(&b.store, "S", &sensor.bucket));
        age.store(super::super::STARTUP.as_secs(), Ordering::Relaxed);
        b.store.merge("rcs_settings.S", &off, 0, 0, true);
        assert!(!b.average_config().enabled);
        b.refresh_average(NOW).unwrap();
        assert_eq!(b.paired_menu().selected.as_deref(), Some("backplate"));
    }

    #[test]
    fn average_metadata_only_edits_publish_and_persist_without_native_pushes() {
        use std::sync::Mutex;
        let (dir, original, sensor) = configured();
        let path = dir.path().join("metadata-store");
        std::fs::write(&path, serde_json::to_vec(&original.store.all()).unwrap()).unwrap();
        let b = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), original.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        b.attach_sensor(sensor);
        b.select_paired("backplate").unwrap();
        let before = b.store.get("rcs_settings.S").unwrap();
        let (mut receiver, _subscription) = b.store.subscribe();
        let published = Arc::new(Mutex::new(None));
        let watched = published.clone();
        b.store.watch(move |o| {
            if o.key == "rcs_settings.S" {
                *watched.lock().unwrap() = o.local_average.clone();
            }
        });
        b.average_command("average_members", &json!([IDS[0], IDS[1]]).to_string(), NOW).unwrap();
        let reloaded = Store::new(&path).get("rcs_settings.S").unwrap();
        let mut expected = Config {members: vec![IDS[0].into(), IDS[1].into()], enabled: false};
        assert_eq!(reloaded.local_average, Some(expected.clone()));
        assert_eq!(*published.lock().unwrap(), Some(expected.clone()));
        b.average_command("average_mode", "ON", NOW).unwrap();
        assert!(Store::new(&path).get("rcs_settings.S").unwrap().local_average.unwrap().enabled);
        expected.enabled = true;
        assert_eq!(*published.lock().unwrap(), Some(expected.clone()));
        b.average_command("average_mode", "OFF", NOW).unwrap();
        assert!(!Store::new(&path).get("rcs_settings.S").unwrap().local_average.unwrap().enabled);
        expected.enabled = false;
        assert_eq!(*published.lock().unwrap(), Some(expected));
        let after = b.store.get("rcs_settings.S").unwrap();
        assert_eq!(before.value, after.value);
        assert_eq!(before.revision, after.revision);
        assert_eq!(before.timestamp, after.timestamp);
        assert!(matches!(receiver.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));
    }

    #[test]
    fn average_configuration_requires_support_and_distinct_existing_physical_members() {
        let absent = test_bridge();
        assert!(absent.apply("mqtt", "average_members", &json!(IDS).to_string()).unwrap_err().contains("-external-temperature"));
        assert!(absent.apply("mqtt", "average_mode", "ON").is_err());
        let (_dir, b, sensor) = configured();
        let external = sensor.bucket.trim_start_matches("kryptonite.");
        for bad in [
            json!([]), json!([IDS[0]]), json!([IDS[0], IDS[0]]),
            json!([IDS[0], "backplate"]), json!([IDS[0], external]),
            json!([IDS[0], "18B4300000000099"]), json!([IDS[0], 2]),
        ] {
            assert!(b.apply("mqtt", "average_members", &bad.to_string()).is_err(), "{bad}");
        }
        assert_eq!(b.average_config().members, IDS);
        assert!(!b.average_config().enabled);
        // The public common apply path configures intent without a sample.
        b.apply("mqtt", "average_members", &json!([IDS[0], IDS[1]]).to_string()).unwrap();
        b.apply("mqtt", "average_mode", "ON").unwrap();
        assert!(b.average_config().enabled);
        assert_eq!(sensor.reading(), None);
        assert!(b.apply("mqtt", "average_mode", "maybe").is_err());
    }

    #[test]
    fn average_local_intent_persists_but_restart_never_replays_a_sample_or_native_metadata() {
        let (dir, original, sensor) = configured();
        let path = dir.path().join("local-store");
        // Copy the fixture's buckets to a durable store before the command.
        std::fs::write(&path, serde_json::to_vec(&original.store.all()).unwrap()).unwrap();
        let b = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), original.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        b.attach_sensor(sensor.clone());
        fill(&b, NOW);
        b.average_command("average_mode", "ON", NOW).unwrap();
        assert_eq!(sensor.reading(), Some(21.0));
        let expected = b.average_config();
        let stored = Store::new(&path);
        let restart = Bridge::new("nestlocal", "homeassistant", "S", stored.clone(), b.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        let new_sensor = Sensor::open(&dir.path().join("identity"), "S", &dir.path().join("settings"), Duration::from_secs(60)).unwrap();
        restart.attach_sensor(new_sensor.clone());
        assert_eq!(restart.average_config(), expected);
        assert_eq!(new_sensor.reading(), None);
        restart.refresh_average(NOW + 1).unwrap();
        fallback(&restart, &new_sensor, NOW + 1);
        let object = stored.get("rcs_settings.S").unwrap();
        assert!(!object.value.contains_key("average_members"));
        assert!(!object.value.contains_key("average_enabled"));
        assert!(!object.value.contains_key("average_temperature"));
        assert_eq!(object.local_average, Some(expected));
        assert_eq!(state(&restart, NOW + 1)["average_temperature"], Value::Null);
        fill(&restart, NOW + 2);
        restart.refresh_average(NOW + 2).unwrap();
        assert_eq!(new_sensor.reading(), Some(21.0));
    }

    #[test]
    fn average_off_releases_fallback_suppression_and_external_input_can_select_after_restart() {
        let (dir, original, sensor) = configured();
        let path = dir.path().join("off-recovery-store");
        std::fs::write(&path, serde_json::to_vec(&original.store.all()).unwrap()).unwrap();
        let b = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), original.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        b.attach_sensor(sensor.clone());
        fill(&b, NOW);
        b.average_command("average_mode", "ON", NOW).unwrap();
        b.refresh_average(NOW + 693).unwrap();
        fallback(&b, &sensor, NOW + 693);
        assert!(b.store.get("rcs_settings.S").unwrap().backplate_selected);

        b.average_command("average_mode", "OFF", NOW + 694).unwrap();
        let saved = Store::new(&path).get("rcs_settings.S").unwrap();
        assert!(!saved.backplate_selected);
        assert!(!saved.local_average.unwrap().enabled);
        let restart = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), b.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        let new_sensor = Sensor::open(&dir.path().join("identity"), "S", &dir.path().join("settings"),
            Duration::from_secs(60)).unwrap();
        restart.attach_sensor(new_sensor.clone());
        restart.apply("mqtt", "external_temperature", "23").unwrap();
        assert_eq!(new_sensor.reading(), Some(23.0));
        assert!(super::super::selected(&restart.store, "S", &new_sensor.bucket));
        assert!(!restart.average_config().enabled);
    }

    #[test]
    fn average_without_carrier_preserves_native_selection_and_off_clears_saved_intent() {
        let (dir, original, _sensor) = configured();
        fill(&original, NOW);
        original.average_command("average_mode", "ON", NOW).unwrap();
        // The next process has no external input carrier, but has a native
        // physical sensor choice and an old enabled averaging intent.
        original.store.merge("rcs_settings.S", &fields! {
            "active_rcs_sensors" => [format!("kryptonite.{}", IDS[1])],
            "rcs_control_setting" => "OVERRIDE",
        }, 0, 0, true);
        let path = dir.path().join("missing-carrier-store");
        std::fs::write(&path, serde_json::to_vec(&original.store.all()).unwrap()).unwrap();
        let restart = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), original.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        let before = restart.store.get("rcs_settings.S").unwrap();
        let (mut updates, _subscription) = restart.store.subscribe();
        assert!(restart.average_config().enabled);
        restart.start_average();
        restart.refresh_average(NOW + 30).unwrap();
        assert_eq!(restart.paired_menu().selected.as_deref(), Some(IDS[1]));
        let after_start = restart.store.get("rcs_settings.S").unwrap();
        assert_eq!(after_start.value, before.value);
        assert_eq!(after_start.backplate_selected, before.backplate_selected);

        restart.apply("mqtt", "average_mode", "OFF").unwrap();
        assert!(!restart.average_config().enabled);
        assert!(!Store::new(&path).get("rcs_settings.S").unwrap().local_average.unwrap().enabled);
        assert!(restart.apply("mqtt", "average_mode", "ON").is_err());
        assert!(restart.apply("mqtt", "average_members", &json!(IDS).to_string()).is_err());
        let after_off = restart.store.get("rcs_settings.S").unwrap();
        assert_eq!(after_off.value, before.value);
        assert_eq!(after_off.revision, before.revision);
        assert_eq!(after_off.timestamp, before.timestamp);
        assert_eq!(after_off.backplate_selected, before.backplate_selected);
        assert_eq!(restart.paired_menu().selected.as_deref(), Some(IDS[1]));
        assert!(matches!(updates.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));
    }

    #[test]
    fn average_off_without_carrier_releases_saved_fallback_before_carrier_returns() {
        let (dir, original, _sensor) = configured();
        original.average_command("average_mode", "ON", NOW).unwrap();
        assert!(original.store.get("rcs_settings.S").unwrap().backplate_selected);
        let path = dir.path().join("carrier-restoration-store");
        std::fs::write(&path, serde_json::to_vec(&original.store.all()).unwrap()).unwrap();
        let absent = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), original.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        let before = absent.store.get("rcs_settings.S").unwrap();
        let (mut updates, _subscription) = absent.store.subscribe();
        absent.start_average();
        absent.apply("mqtt", "average_mode", "OFF").unwrap();
        let saved = Store::new(&path).get("rcs_settings.S").unwrap();
        assert!(!saved.local_average.as_ref().unwrap().enabled);
        assert!(!saved.backplate_selected);
        assert_eq!(saved.value, before.value);
        assert_eq!(saved.revision, before.revision);
        assert_eq!(saved.timestamp, before.timestamp);
        assert!(matches!(updates.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));

        let restored = Bridge::new("nestlocal", "homeassistant", "S", Store::new(&path), absent.outdoor.clone(),
            None, false, crate::thermostat::naming::Naming::load("/nonexistent/nestlocal-ha.json", "S", None, None));
        let carrier = Sensor::open(&dir.path().join("identity"), "S", &dir.path().join("settings"),
            Duration::from_secs(60)).unwrap();
        restored.attach_sensor(carrier.clone());
        restored.apply("mqtt", "external_temperature", "23").unwrap();
        assert_eq!(carrier.reading(), Some(23.0));
        assert!(super::super::selected(&restored.store, "S", &carrier.bucket));
        assert!(!restored.average_config().enabled);
    }
}
