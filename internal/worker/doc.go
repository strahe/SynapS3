// Package worker runs background tasks. A task type is a Handler with a
// Definition registered in a Registry; Service enqueues rounds of work and
// Engine claims, runs, and settles them. Add a task type only when the work
// needs its own failure and retry boundary.
//
// Each claim increments the task's claim generation, which fences it: lease
// renewals, checkpoints, effect admissions, and settlements succeed only while
// the task is running under that generation with an unexpired lease. When the
// lease becomes uncertain, the Engine cancels the handler and discards its
// result.
//
// A claim runs in execute or recover mode. Only execute mode may start an
// external effect (a chain transaction or a write to a storage provider), and
// only through [Execution.WithCheckpointedEffect]. Recover mode
// observes recorded evidence until a result resumes execute mode, and a claim
// whose lease expired or whose settlement did not commit is always reclaimed
// in recover mode. An effect is resent automatically only when its protocol
// makes the resend provably safe; otherwise the task stops for an operator.
//
// Task status never proves whether an effect happened; domain ledgers do. A
// fact that was paid for or signed is recorded in a ledger row keyed by what
// it acts on, never only in task events or checkpoints. Where a task round
// owns a domain row, record that round on the row and guard writes by it.
package worker
