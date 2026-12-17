//! SE2331's restore guard in the sims, also in a release build (SE2334): a
//! seed during which an engine counted a restore conflict fails, though its
//! body passed. Its own test binary, because the count is process-wide and
//! would fail any sim running beside it.

#![allow(clippy::unwrap_used)]

use sprig_testkit::sim::{FaultPlan, Sim};

#[test]
fn a_seed_that_counted_a_restore_conflict_fails() {
    let sim = Sim::new("sim_guard");
    let clean = sim.run_once(1, &FaultPlan::default(), &|_w, _p| async { Ok(()) });
    assert_eq!(clean.result, Ok(()), "a seed with no conflict passes");
    let tripped = sim.run_once(2, &FaultPlan::default(), &|_w, _p| async {
        sprig_engine::txn::count_restore_conflict_for_test();
        Ok(())
    });
    let err = tripped.result.unwrap_err();
    assert!(err.contains("SE2331 guard: 1 restore conflict"), "{err}");
    let after = sim.run_once(3, &FaultPlan::default(), &|_w, _p| async { Ok(()) });
    assert_eq!(after.result, Ok(()), "only the seed that counted one fails");
}
