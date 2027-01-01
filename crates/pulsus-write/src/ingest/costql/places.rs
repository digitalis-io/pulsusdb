//! Who may have parts under way: the parts of one tenant, and the disk space
//! of all, counted under one lock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pulsus_costql::errors::CostError;

/// The two limits of one PulsusDB.
#[derive(Debug)]
pub struct Places {
    tenant_parts: u32,
    spool_bytes: u64,
    taken: Mutex<Taken>,
}

#[derive(Debug, Default)]
struct Taken {
    /// The parts of each tenant that has one.
    parts: HashMap<String, u32>,
    bytes: u64,
}

impl Places {
    pub fn new(tenant_parts: u32, spool_bytes: u64) -> Arc<Places> {
        Arc::new(Places {
            tenant_parts,
            spool_bytes,
            taken: Mutex::default(),
        })
    }

    /// A place for a part of `bytes`, until the guard is dropped.
    pub fn take(self: &Arc<Self>, tenant: &str, bytes: u64) -> Result<Place, CostError> {
        let mut taken = self.taken();
        let parts = taken.parts.get(tenant).copied().unwrap_or(0);
        if parts >= self.tenant_parts {
            return Err(CostError::NotNow(format!(
                "{parts} parts of this tenant are under way"
            )));
        }
        if self.spool_bytes - taken.bytes < bytes {
            return Err(CostError::NotNow(
                "the disk space for arriving parts is taken".to_owned(),
            ));
        }
        taken.parts.insert(tenant.to_owned(), parts + 1);
        taken.bytes += bytes;
        Ok(Place {
            places: Arc::clone(self),
            tenant: tenant.to_owned(),
            bytes,
        })
    }

    /// The parts of `tenant` under way.
    pub fn parts_of(&self, tenant: &str) -> u32 {
        self.taken().parts.get(tenant).copied().unwrap_or(0)
    }

    fn taken(&self) -> MutexGuard<'_, Taken> {
        self.taken.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One part under way. It is given back when this is dropped.
#[derive(Debug)]
pub struct Place {
    places: Arc<Places>,
    tenant: String,
    bytes: u64,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut taken = self.places.taken();
        taken.bytes -= self.bytes;
        let parts = taken.parts.remove(&self.tenant).unwrap_or(0);
        if parts > 1 {
            taken.parts.insert(self.tenant.clone(), parts - 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    /// T22: one tenant alone always leaves a place to another.
    #[test]
    fn room_for_every_tenant() {
        let places = Places::new(3, 8 * GIB);
        let refused = |tenant: &str, bytes: u64| {
            let refusal = places.take(tenant, bytes).expect_err("no place is left");
            refusal.text()
        };
        let mut of_t1: Vec<Place> = (0..3)
            .map(|_| places.take("t1", 2 * GIB).expect("a place for t1"))
            .collect();
        assert_eq!(
            refused("t1", 1),
            "SOURCE_UNAVAILABLE: 3 parts of this tenant are under way; send it again"
        );
        let of_t2 = places.take("t2", 2 * GIB).expect("a place for t2");
        assert_eq!(
            refused("t3", 1),
            "SOURCE_UNAVAILABLE: the disk space for arriving parts is taken; send it again"
        );
        drop(of_t1.pop());
        let of_t3 = places.take("t3", 1).expect("a place for t3");
        assert_eq!(
            ["t1", "t2", "t3"].map(|tenant| places.parts_of(tenant)),
            [2, 1, 1]
        );

        // Dropped by an error on the way, a place is given back too.
        let fails = |place: Place| -> Result<(), CostError> {
            let _place = place;
            Err(CostError::NotReady)
        };
        drop((of_t1, of_t3));
        assert!(fails(of_t2).is_err());
        assert_eq!(
            ["t1", "t2", "t3"].map(|tenant| places.parts_of(tenant)),
            [0; 3]
        );
        assert!(places.take("t4", 8 * GIB).is_ok());
    }
}
