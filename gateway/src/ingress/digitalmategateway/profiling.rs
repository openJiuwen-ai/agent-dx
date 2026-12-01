//! Connection setup observations on the DigitalMate application entry.
use std::{
    sync::Once,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Off,
    Connection,
}

impl Mode {
    fn parse(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("connection") => Self::Connection,
            Some(mode @ ("summary" | "trace")) => {
                static LEGACY_MODE_WARNING: Once = Once::new();
                LEGACY_MODE_WARNING.call_once(|| {
                    tracing::warn!(
                        event = "digitalmate_profiling_legacy_mode",
                        configured_mode = mode,
                        effective_mode = "connection",
                        "DIGITALMATE_PROFILING_MODE legacy value selects connection profiling"
                    );
                });
                Self::Connection
            }
            _ => Self::Off,
        }
    }
}

pub(super) struct ConnectionObservation {
    mode: Mode,
    connection_id: Uuid,
    started: Instant,
}

impl ConnectionObservation {
    pub(super) fn from_environment(application: &str) -> Self {
        let value = std::env::var("DIGITALMATE_PROFILING_MODE").ok();
        Self {
            mode: if application == "digitalmate" {
                Mode::parse(value.as_deref())
            } else {
                Mode::Off
            },
            connection_id: Uuid::new_v4(),
            started: Instant::now(),
        }
    }

    pub(super) fn stage(&self, phase: &'static str) -> Stage<'_> {
        Stage {
            observation: self,
            phase,
            started: Instant::now(),
            finished: false,
        }
    }

    pub(super) fn annotate_response<B>(&self, response: &mut http::Response<B>) {
        if self.mode == Mode::Off {
            return;
        }
        // A generated observation identifier has no routing or authorization meaning.
        if let Ok(value) = http::HeaderValue::from_str(&self.connection_id.to_string()) {
            response
                .headers_mut()
                .insert("x-digitalmate-observation-id", value);
        }
    }
}

pub(super) struct Stage<'a> {
    observation: &'a ConnectionObservation,
    phase: &'static str,
    started: Instant,
    finished: bool,
}

impl Stage<'_> {
    pub(super) fn finish(mut self, status: &'static str) {
        self.emit(status);
        self.finished = true;
    }

    fn emit(&self, status: &'static str) {
        if self.observation.mode == Mode::Off {
            return;
        }
        let at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|value| value.as_millis().to_string());
        let (trace_id, span_id) = adx_observability::trace::log_context();
        tracing::info!(
            target: "digitalmate.performance",
            schema_version = 1,
            event_type = "digitalmate_gateway_connection_stage",
            event_id = %Uuid::new_v4(),
            connection_id = %self.observation.connection_id,
            trace_id,
            span_id,
            profiling_mode = "connection",
            phase = self.phase,
            transition = "finished",
            status,
            at_ms = at_ms.as_deref(),
            duration_ms = self.started.elapsed().as_secs_f64() * 1000.0,
            connection_elapsed_ms = self.observation.started.elapsed().as_secs_f64() * 1000.0,
            evidence_scope = "authorized_application_connection",
            frame_observation = "disabled_by_mode",
            "DigitalMate connection timing"
        );
    }
}

impl Drop for Stage<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // Early returns, cancellation and panic cannot be distinguished here.
            self.emit("ended_without_observed_result");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[derive(Clone)]
    struct Writer(Arc<Mutex<Vec<u8>>>);
    impl Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn captured(mode: Mode, finish: bool) -> String {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = Writer(buffer.clone());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let observation = ConnectionObservation {
                mode,
                connection_id: Uuid::new_v4(),
                started: Instant::now(),
            };
            let stage = observation.stage("gateway.selection");
            if finish {
                stage.finish("ok");
            }
        });
        let bytes = buffer.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn enabled_values_only_record_connection_completions() {
        let mode = Mode::parse(Some("connection"));
        assert!(mode == Mode::Connection);
        let output = captured(mode, true);
        assert_eq!(output.lines().count(), 1);
        assert!(output.contains("gateway.selection"));
        assert!(output.contains("disabled_by_mode"));
        assert!(!output.contains("ended_without_observed_result"));
        assert!(captured(Mode::Off, true).is_empty());
    }

    #[test]
    fn legacy_modes_select_connection_and_warn_once() {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let writer = Writer(buffer.clone());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            for value in ["connection", "summary", "summary", "trace"] {
                assert!(Mode::parse(Some(value)) == Mode::Connection);
            }
        });
        let output = String::from_utf8(buffer.lock().unwrap().clone()).unwrap();
        assert_eq!(output.lines().count(), 1);
        assert!(output.contains("WARN"));
        assert!(output.contains("configured_mode=\"summary\""));
        assert!(output.contains("effective_mode=\"connection\""));
    }

    #[test]
    fn unobserved_result_never_claims_success() {
        let output = captured(Mode::Connection, false);
        assert_eq!(output.lines().count(), 1);
        assert!(output.contains("ended_without_observed_result"));
        assert!(output.contains("disabled_by_mode"));
    }

    #[test]
    fn invalid_or_unset_mode_is_disabled() {
        assert!(Mode::parse(None) == Mode::Off);
        assert!(Mode::parse(Some("typo")) == Mode::Off);
    }

    #[test]
    fn response_observation_does_not_change_body_or_status_and_is_opt_in() {
        let mut response = http::Response::builder()
            .status(101)
            .body("unchanged")
            .unwrap();
        let observation = ConnectionObservation {
            mode: Mode::Connection,
            connection_id: Uuid::new_v4(),
            started: Instant::now(),
        };
        observation.annotate_response(&mut response);
        assert_eq!(response.status(), 101);
        assert_eq!(response.body(), &"unchanged");
        assert_eq!(
            response.headers()["x-digitalmate-observation-id"],
            observation.connection_id.to_string()
        );
        let mut disabled = http::Response::new("unchanged");
        ConnectionObservation {
            mode: Mode::Off,
            connection_id: Uuid::new_v4(),
            started: Instant::now(),
        }
        .annotate_response(&mut disabled);
        assert!(!disabled
            .headers()
            .contains_key("x-digitalmate-observation-id"));
    }
}
