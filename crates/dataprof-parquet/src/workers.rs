//! Short-lived threads for the independent work of one batch.
//!
//! The threads start and end inside [`run`]. Nothing outlives the call, so a
//! process that forks after a profile, as Python's `multiprocessing` does on
//! Linux, has no pool whose threads are missing in the child.

use std::sync::{Mutex, PoisonError};

/// Give each job to the first free thread, the calling one included, and
/// return the state each thread built up.
///
/// `threads` is a ceiling: a thread the system refuses to start leaves its
/// share to the others. A panic in a job reaches the caller.
pub(crate) fn run<T: Send, S: Send>(
    threads: usize,
    jobs: Vec<T>,
    start: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, T) + Sync,
) -> Vec<S> {
    let helpers = threads.min(jobs.len()).saturating_sub(1);
    let queue = Mutex::new(jobs.into_iter());
    let take_jobs = || {
        let mut state = start();
        loop {
            // A statement of its own, so the lock is free while the job runs.
            let job = queue.lock().unwrap_or_else(PoisonError::into_inner).next();
            let Some(job) = job else { break state };
            work(&mut state, job);
        }
    };
    if helpers == 0 {
        return vec![take_jobs()];
    }
    std::thread::scope(|scope| {
        let mut running = Vec::with_capacity(helpers);
        for _ in 0..helpers {
            match std::thread::Builder::new()
                .name("dataprof".into())
                .spawn_scoped(scope, take_jobs)
            {
                Ok(handle) => running.push(handle),
                Err(_) => break,
            }
        }
        let mut states = vec![take_jobs()];
        for handle in running {
            match handle.join() {
                Ok(state) => states.push(state),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        states
    })
}

#[cfg(test)]
mod tests {
    use super::run;
    use std::sync::Barrier;

    #[test]
    fn every_job_runs_once_whatever_the_thread_count() {
        for threads in [0, 1, 2, 7, 64] {
            for jobs in [0, 1, 5, 200] {
                let states = run(
                    threads,
                    (0..jobs).collect(),
                    Vec::new,
                    |done, job: usize| {
                        done.push(job);
                    },
                );
                assert!(states.len() <= threads.min(jobs).max(1), "{threads} {jobs}");
                let mut done = states.concat();
                done.sort_unstable();
                assert_eq!(done, (0..jobs).collect::<Vec<_>>(), "{threads} {jobs}");
            }
        }
    }

    #[test]
    fn jobs_run_at_the_same_time() {
        // Three jobs that each wait for the other two finish only together.
        let barrier = Barrier::new(3);
        run(
            3,
            vec![(); 3],
            || (),
            |(), ()| {
                barrier.wait();
            },
        );
    }

    #[test]
    fn a_panic_in_a_job_reaches_the_caller() {
        let caught = std::panic::catch_unwind(|| {
            run(
                4,
                (0..8).collect(),
                || (),
                |(), job: usize| {
                    assert_ne!(job, 5, "job five");
                },
            )
        });
        assert!(caught.is_err());
    }
}
