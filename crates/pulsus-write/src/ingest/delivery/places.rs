//! Who may have parts under way: the parts of one tenant, and the disk space
//! of all, counted under one lock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use pulsus_delivery::errors::DeliveryError;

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

    /// A place for a part of `tenant`, and room for its `bytes`, each until
    /// its guard is dropped.
    pub fn take(
        self: &Arc<Self>,
        tenant: &str,
        bytes: u64,
    ) -> Result<(Place, Room), DeliveryError> {
        let mut taken = self.taken();
        let parts = taken.parts.get(tenant).copied().unwrap_or(0);
        if parts >= self.tenant_parts {
            return Err(DeliveryError::NotNow(format!(
                "{parts} parts of this tenant are under way"
            )));
        }
        if self.spool_bytes - taken.bytes < bytes {
            return Err(DeliveryError::NotNow(
                "the disk space for arriving parts is taken".to_owned(),
            ));
        }
        taken.parts.insert(tenant.to_owned(), parts + 1);
        taken.bytes += bytes;
        let place = Place {
            places: Arc::clone(self),
            tenant: tenant.to_owned(),
        };
        let room = Room {
            places: Arc::clone(self),
            bytes,
        };
        Ok((place, room))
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
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut taken = self.places.taken();
        let parts = taken.parts.remove(&self.tenant).unwrap_or(0);
        if parts > 1 {
            taken.parts.insert(self.tenant.clone(), parts - 1);
        }
    }
}

/// The disk space of one part's file. It is given back when this is dropped.
#[derive(Debug)]
pub struct Room {
    places: Arc<Places>,
    bytes: u64,
}

impl Drop for Room {
    fn drop(&mut self) {
        self.places.taken().bytes -= self.bytes;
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
        let (mut of_t1, mut rooms): (Vec<Place>, Vec<Room>) = (0..3)
            .map(|_| places.take("t1", 2 * GIB).expect("a place for t1"))
            .unzip();
        let tenant_is_full =
            "SOURCE_UNAVAILABLE: 3 parts of this tenant are under way; send it again";
        assert_eq!(refused("t1", 1), tenant_is_full);
        let of_t2 = places.take("t2", 2 * GIB).expect("a place for t2");
        assert_eq!(
            refused("t3", 1),
            "SOURCE_UNAVAILABLE: the disk space for arriving parts is taken; send it again"
        );
        // A part whose file is closed is still under way.
        drop(rooms.pop());
        let of_t3 = places.take("t3", 2 * GIB).expect("a place for t3");
        assert_eq!(refused("t1", 1), tenant_is_full);
        drop(of_t1.pop());
        assert_eq!(
            ["t1", "t2", "t3"].map(|tenant| places.parts_of(tenant)),
            [2, 1, 1]
        );

        // Dropped by an error on the way, both are given back too.
        let fails = |taken: (Place, Room)| -> Result<(), DeliveryError> {
            let _taken = taken;
            Err(DeliveryError::NotReady)
        };
        drop((of_t1, of_t3, rooms));
        assert!(fails(of_t2).is_err());
        assert_eq!(
            ["t1", "t2", "t3"].map(|tenant| places.parts_of(tenant)),
            [0; 3]
        );
        assert!(places.take("t4", 8 * GIB).is_ok());
    }
}
