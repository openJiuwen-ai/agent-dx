//! Temporary reservations use the normal Admission ledger. The token only
//! identifies who may release/transfer that hold; it is not a second ledger.
use super::*;
use adx_core::scheduling::{select_devices, DeviceAllocation};

#[derive(Clone, Debug)]
pub struct LocalReservation {
    pub token: Option<String>,
    pub devices: Vec<DeviceAllocation>,
}
pub(crate) struct LocalHold {
    pub spec: EnvironmentSpec,
    pub token: String,
    pub devices: Vec<DeviceAllocation>,
}
impl Adxlet {
    pub fn reserve_local(&self, spec: &EnvironmentSpec) -> Result<LocalReservation> {
        if self.is_stopping() {
            return Err(Error::Unavailable("node is stopping".into()));
        }
        if self.authority_pending() {
            return Err(Error::Unavailable(
                "node authority reconciliation pending".into(),
            ));
        }
        spec.validate()?;
        if self.is_draining() {
            return Err(Error::Unavailable("node draining".into()));
        }
        let environments = self
            .environments
            .lock()
            .expect("shared state lock poisoned");
        let mut holds = self.local_holds.lock().expect("shared state lock poisoned");
        if let Some((old, assignment, _)) = environments.get(&spec.id) {
            if old != spec {
                return Err(Error::Conflict);
            }
            // Paused adoption can leave the original create claim unresolved.
            let hold = holds.get(&spec.id).filter(|hold| hold.spec == *spec);
            return Ok(LocalReservation {
                token: hold.map(|hold| hold.token.clone()),
                devices: hold
                    .map_or_else(|| assignment.devices.clone(), |hold| hold.devices.clone()),
            });
        }
        if let Some(hold) = holds.get(&spec.id) {
            if hold.spec != *spec {
                return Err(Error::Conflict);
            }
            return Ok(LocalReservation {
                token: Some(hold.token.clone()),
                devices: hold.devices.clone(),
            });
        }
        // Persist before taking admission. Isolation can change while we wait.
        self.services.upgrade.record_action(&spec.id, 0, "create")?;
        let mut admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        let devices = select_devices(&spec.scheduling.devices, &admission.devices.available());
        let _upgrade = self.services.upgrade.guard_local_create(&spec.id)?;
        let devices = devices?;
        let token = format!("local-claim:{}", uuid::Uuid::new_v4());
        admission.reserve(
            &token,
            spec,
            &Assignment {
                environment_id: spec.id.clone(),
                node_id: self.node_id.clone(),
                shard_id: 0,
                generation: 0,
                devices: devices.clone(),
            },
        )?;
        holds.insert(
            spec.id.clone(),
            LocalHold {
                spec: spec.clone(),
                token: token.clone(),
                devices: devices.clone(),
            },
        );
        Ok(LocalReservation {
            token: Some(token),
            devices,
        })
    }
    /// Release an unstarted hold after definitive loss or its original deadline.
    /// Adopted Controllers own separate reservations and are unaffected.
    pub fn release_local(&self, id: &str, reservation: &LocalReservation) -> Result<()> {
        let mut holds = self.local_holds.lock().expect("shared state lock poisoned");
        if let Some(hold) = holds.get(id) {
            if reservation.token.as_ref() == Some(&hold.token) {
                self.services
                    .admission
                    .lock()
                    .expect("shared state lock poisoned")
                    .release(&hold.token)?;
                holds.remove(id);
            }
        }
        Ok(())
    }
    pub(crate) fn adopt_local(
        &self,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
    ) -> Result<bool> {
        let mut holds = self.local_holds.lock().expect("shared state lock poisoned");
        let Some(hold) = holds.get(&spec.id) else {
            return Ok(false);
        };
        if hold.spec != *spec {
            return Err(Error::Conflict);
        }
        let mut admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        let adopted = hold.devices == assignment.devices;
        if adopted {
            let runtime_id = adx_core::runtime_id(&spec.id, assignment.generation);
            let Admission {
                ledger, devices, ..
            } = &mut *admission;
            ledger.transfer_with_devices(devices, &hold.token, &runtime_id)?;
        } else {
            admission.release(&hold.token)?;
        }
        holds.remove(&spec.id);
        Ok(adopted)
    }
}
