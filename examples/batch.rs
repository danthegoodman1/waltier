//! Rebuild dependent ID allocations together after a competing writer commits.
use std::sync::Arc;
use waltier::{Lsn, MemoryStore, MutationOutcome, Options, WalApp, WalError, WalTier, WriteError};

struct Allocator;
struct State {
    next_id: u64,
    allocated: Vec<u64>,
}
impl WalApp for Allocator {
    type State = State;
    fn init(&self) -> State {
        State {
            next_id: 0,
            allocated: vec![],
        }
    }
    fn apply(&self, state: &mut State, _: Lsn, entry: &[u8]) {
        let id = u64::from_le_bytes(entry.try_into().unwrap());
        assert_eq!(id, state.next_id);
        state.allocated.push(id);
        state.next_id += 1;
    }
}

fn allocate(wal: &mut WalTier<Allocator>, count: u64) -> Result<std::ops::Range<Lsn>, WriteError> {
    wal.write_batch_with(|state| {
        (state.next_id..state.next_id + count)
            .map(|id| id.to_le_bytes().to_vec())
            .collect()
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    for attempts in [1, 2] {
        let store = Arc::new(MemoryStore::new());
        let mut first = WalTier::open(store.clone(), Allocator, Options::default())?;
        let mut second = WalTier::open(
            store,
            Allocator,
            Options {
                max_write_attempts: attempts,
                ..Options::default()
            },
        )?;

        // Both handles begin at ID 0. The first one wins.
        assert_eq!(allocate(&mut first, 1)?, 0..1);
        let accepted = match allocate(&mut second, 2) {
            Err(e)
                if e.outcome == MutationOutcome::NotApplied
                    && matches!(e.source, WalError::Contention { .. }) =>
            {
                // Retry the count. The old candidate still includes ID 0.
                allocate(&mut second, 2)?
            }
            result => result?,
        };
        assert_eq!(accepted, 1..3);
        assert_eq!(second.state().allocated, [0, 1, 2]);
        println!(
            "accepted LSNs {accepted:?}, allocated IDs {:?}",
            second.state().allocated
        );
        second.close()?;
        first.close()?;
    }
    Ok(())
}
