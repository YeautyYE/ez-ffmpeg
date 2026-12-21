//! Callback quiescence and poison-latch lifecycle helpers shared by
//! `CALLBACK-001` Kani/Miri proofs and `InterruptState`.

use std::sync::atomic::{AtomicI64, Ordering};

pub(in crate::core::context) fn should_interrupt_output_at(
    status: usize,
    abort_status: usize,
    end_status: usize,
    finalizing_outputs: usize,
    end_grace_start_us: &AtomicI64,
    now_us: i64,
    grace_us: i64,
) -> bool {
    if status == abort_status {
        return true;
    }
    if status != end_status {
        return false;
    }
    if finalizing_outputs > 0 {
        return false;
    }
    let start = match end_grace_start_us.compare_exchange(
        0,
        now_us,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => now_us,
        Err(previous) => previous,
    };
    now_us.saturating_sub(start) > grace_us
}

pub(crate) trait DecoderLifecycleOps {
    fn free_dec_ctx_joining_workers(&mut self);
    fn drop_dp_arc(&mut self);
    fn release_thread_done_slot(&mut self);
}

pub(crate) fn run_decoder_teardown<O: DecoderLifecycleOps>(ops: &mut O) {
    ops.free_dec_ctx_joining_workers();
    ops.drop_dp_arc();
    ops.release_thread_done_slot();
}

pub(crate) trait SchedulerLifecycleOps {
    fn publish_terminal_status(&mut self);
    fn wake_waiters(&mut self);
    fn wait_for_all_workers_closing_contexts(&mut self);
    fn drop_interrupt_state_arc(&mut self);
}

pub(crate) fn run_scheduler_interrupt_teardown<O: SchedulerLifecycleOps>(
    ops: &mut O,
    already_stopping: bool,
) {
    if !already_stopping {
        ops.publish_terminal_status();
    }
    ops.wake_waiters();
    ops.wait_for_all_workers_closing_contexts();
    ops.drop_interrupt_state_arc();
}

pub(crate) fn dispatch_avio_call<F, T>(
    poisoned: &mut bool,
    invalid_input: bool,
    err_val: T,
    call: F,
) -> Result<T, T>
where
    F: FnOnce() -> Result<T, ()>,
{
    if invalid_input {
        return Err(err_val);
    }
    if *poisoned {
        return Err(err_val);
    }
    match call() {
        Ok(v) => Ok(v),
        Err(()) => {
            *poisoned = true;
            Err(err_val)
        }
    }
}

#[cfg(any(test, kani))]
mod model {
    use super::*;

    pub(crate) const CB_VIOL_DEC_UAF: u32 = 1 << 0;
    pub(crate) const CB_VIOL_DEC_SLOT_ORDER: u32 = 1 << 1;
    pub(crate) const CB_VIOL_SCHED_ARC_UAF: u32 = 1 << 2;
    pub(crate) const CB_VIOL_SCHED_EARLY_DROP: u32 = 1 << 3;
    pub(crate) const CB_VIOL_SCHED_MISS_TERMINAL: u32 = 1 << 4;

    pub(crate) struct DecoderModel {
        pub(crate) dec_ctx_live: bool,
        pub(crate) dp_arc_live: bool,
        pub(crate) slot_live: bool,
        pub(crate) callback_ran: bool,
        pub(crate) violations: u32,
    }

    impl DecoderModel {
        pub(crate) fn new() -> Self {
            Self {
                dec_ctx_live: true,
                dp_arc_live: true,
                slot_live: true,
                callback_ran: false,
                violations: 0,
            }
        }

        pub(crate) fn invoke_get_format(&mut self) {
            if self.dec_ctx_live {
                if !self.dp_arc_live {
                    self.violations |= CB_VIOL_DEC_UAF;
                }
                self.callback_ran = true;
            }
        }
    }

    impl DecoderLifecycleOps for DecoderModel {
        fn free_dec_ctx_joining_workers(&mut self) {
            self.invoke_get_format();
            self.dec_ctx_live = false;
        }

        fn drop_dp_arc(&mut self) {
            if self.dec_ctx_live {
                self.violations |= CB_VIOL_DEC_UAF;
            }
            self.dp_arc_live = false;
        }

        fn release_thread_done_slot(&mut self) {
            if self.dec_ctx_live || self.dp_arc_live {
                self.violations |= CB_VIOL_DEC_SLOT_ORDER;
            }
            self.slot_live = false;
        }
    }

    pub(crate) struct SchedulerModel {
        pub(crate) status_terminal: bool,
        pub(crate) waiters_woken: bool,
        pub(crate) active_workers: usize,
        pub(crate) interrupt_arc_live: bool,
        pub(crate) saw_post_open_callback: bool,
        pub(crate) violations: u32,
    }

    impl SchedulerModel {
        pub(crate) fn new(already_stopping: bool, active_workers: usize) -> Self {
            Self {
                status_terminal: already_stopping,
                waiters_woken: false,
                active_workers,
                interrupt_arc_live: true,
                saw_post_open_callback: false,
                violations: 0,
            }
        }

        pub(crate) fn invoke_async_interrupt_between_open_and_close(&mut self) {
            if self.active_workers > 0 {
                if !self.interrupt_arc_live {
                    self.violations |= CB_VIOL_SCHED_ARC_UAF;
                }
                self.saw_post_open_callback = true;
            }
        }
    }

    impl SchedulerLifecycleOps for SchedulerModel {
        fn publish_terminal_status(&mut self) {
            self.status_terminal = true;
        }

        fn wake_waiters(&mut self) {
            if !self.status_terminal {
                self.violations |= CB_VIOL_SCHED_MISS_TERMINAL;
            }
            self.waiters_woken = true;
        }

        fn wait_for_all_workers_closing_contexts(&mut self) {
            if !self.status_terminal {
                self.violations |= CB_VIOL_SCHED_MISS_TERMINAL;
            }
            while self.active_workers > 0 {
                self.invoke_async_interrupt_between_open_and_close();
                self.active_workers -= 1;
            }
        }

        fn drop_interrupt_state_arc(&mut self) {
            if self.active_workers > 0 {
                self.violations |= CB_VIOL_SCHED_EARLY_DROP;
                self.violations |= CB_VIOL_SCHED_ARC_UAF;
            }
            self.interrupt_arc_live = false;
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::model::*;
    use super::*;

    #[kani::proof]
    fn verify_decoder_callback_quiescence_order() {
        let mut model = DecoderModel::new();
        let cb_before_teardown: bool = kani::any();
        if cb_before_teardown {
            model.invoke_get_format();
        }
        run_decoder_teardown(&mut model);
        kani::assert(
            (model.violations & CB_VIOL_DEC_UAF) == 0,
            "[PROP:CB-DEC-QUIESCE] dp_arc must remain live until avcodec_free_context joins workers",
        );
        kani::assert(
            (model.violations & CB_VIOL_DEC_SLOT_ORDER) == 0,
            "[PROP:CB-DEC-SLOT-ORDER] thread_done slot must release after dec_ctx and dp_arc drop",
        );
        kani::assert(
            !model.dec_ctx_live && !model.dp_arc_live && !model.slot_live,
            "[PROP:CB-DEC-SLOT-ORDER] decoder resources must all be released",
        );
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn verify_scheduler_interrupt_drain_and_grace() {
        let already_stopping: bool = kani::any();
        let workers: usize = kani::any();
        kani::assume(workers <= 4);
        let mut model = SchedulerModel::new(already_stopping, workers);
        let async_cb: bool = kani::any();
        if async_cb {
            model.invoke_async_interrupt_between_open_and_close();
        }
        run_scheduler_interrupt_teardown(&mut model, already_stopping);
        kani::assert(
            (model.violations & CB_VIOL_SCHED_ARC_UAF) == 0,
            "[PROP:CB-SCHED-ARC-ALIVE] InterruptState Arc must stay live across post-open async callbacks until close drains",
        );
        kani::assert(
            (model.violations & CB_VIOL_SCHED_EARLY_DROP) == 0,
            "[PROP:CB-SCHED-WAIT-BEFORE-DROP] InterruptState Arc must not drop before all workers finish closing contexts",
        );
        kani::assert(
            (model.violations & CB_VIOL_SCHED_MISS_TERMINAL) == 0,
            "[PROP:CB-SCHED-WAIT-BEFORE-DROP] terminal status must be published before waking/waiting",
        );

        let now_us: i64 = kani::any();
        let start_us: i64 = kani::any();
        let grace_us: i64 = 500_000;
        let finalizing: usize = kani::any();
        let status: usize = kani::any();
        let grace = AtomicI64::new(start_us);
        let cut = should_interrupt_output_at(status, 3, 2, finalizing, &grace, now_us, grace_us);
        if status == 3 {
            kani::assert(cut, "[PROP:CB-INT-GRACE-SAFE] STATUS_ABORT must always interrupt output");
        } else if status != 2 || finalizing > 0 {
            kani::assert(!cut, "[PROP:CB-INT-GRACE-SAFE] non-terminal or finalizing output must not be cut");
        }
    }

    #[kani::proof]
    fn verify_avio_poison_latch_and_no_reentry() {
        let mut poisoned = false;
        let mut invocations = 0usize;
        let invalid_first: bool = kani::any();
        let panic_second: bool = kani::any();

        let _ = dispatch_avio_call(&mut poisoned, invalid_first, -5i32, || {
            invocations += 1;
            Ok(4)
        });
        if invalid_first {
            kani::assert(
                !poisoned && invocations == 0,
                "[PROP:CB-AVIO-POISON-LATCH] invalid length must not poison or enter closure",
            );
        }

        let _ = dispatch_avio_call(&mut poisoned, false, -5i32, || {
            invocations += 1;
            if panic_second {
                Err(())
            } else {
                Ok(8)
            }
        });
        let before_third = invocations;
        let third = dispatch_avio_call(&mut poisoned, false, -5i32, || {
            invocations += 1;
            Ok(16)
        });
        if panic_second {
            kani::assert(
                poisoned && third == Err(-5) && invocations == before_third,
                "[PROP:CB-AVIO-POISON-LATCH] poisoned AVIO must never re-enter user closure",
            );
        } else {
            kani::assert(
                !poisoned && third == Ok(16),
                "[PROP:CB-AVIO-POISON-LATCH] unpoisoned AVIO must continue executing",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::model::*;
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    #[test]
    fn miri_decoder_teardown_keeps_arc_live_during_callback() {
        let mut m = DecoderModel::new();
        let dp = Arc::new(AtomicBool::new(false));
        let borrowed = Arc::as_ptr(&dp);
        // SAFETY: `dp` remains alive across callback invocation before teardown drops it.
        unsafe {
            assert!(!(*borrowed).load(Ordering::Acquire));
        }
        run_decoder_teardown(&mut m);
        assert_eq!(m.violations, 0);
        assert!(m.callback_ran && !m.slot_live);
        drop(dp);
    }

    #[test]
    fn miri_scheduler_allows_async_callbacks_between_open_and_close() {
        let mut m = SchedulerModel::new(false, 2);
        let state = Arc::new(AtomicI64::new(0));
        let raw = Arc::as_ptr(&state);
        m.invoke_async_interrupt_between_open_and_close();
        // SAFETY: `state` stays alive while `m.active_workers > 0`.
        let cut = unsafe {
            should_interrupt_output_at(2, 3, 2, 0, &*raw, i64::MAX, 500_000)
        };
        assert!(!cut);
        run_scheduler_interrupt_teardown(&mut m, false);
        assert_eq!(m.violations, 0);
        assert!(m.saw_post_open_callback && !m.interrupt_arc_live);

        let neg_grace = AtomicI64::new(i64::MIN);
        assert!(should_interrupt_output_at(2, 3, 2, 0, &neg_grace, i64::MAX, 500_000));
        assert!(should_interrupt_output_at(3, 3, 2, 1, &neg_grace, 0, 500_000));
        assert!(!should_interrupt_output_at(2, 3, 2, 1, &neg_grace, i64::MAX, 500_000));
    }

    #[test]
    fn miri_avio_poison_latch_blocks_reentry_without_poisoning_bad_len() {
        let mut poisoned = false;
        let mut calls = 0usize;
        assert_eq!(
            dispatch_avio_call(&mut poisoned, true, -5, || {
                calls += 1;
                Ok(1)
            }),
            Err(-5)
        );
        assert!(!poisoned && calls == 0);
        assert_eq!(
            dispatch_avio_call(&mut poisoned, false, -5, || {
                calls += 1;
                Err(())
            }),
            Err(-5)
        );
        assert!(poisoned && calls == 1);
        assert_eq!(
            dispatch_avio_call(&mut poisoned, false, -5, || {
                calls += 1;
                Ok(2)
            }),
            Err(-5)
        );
        assert_eq!(calls, 1);
    }
}
