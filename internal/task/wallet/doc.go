// Package wallet runs wallet operations. Before calling the wallet, a task
// records the operation's broadcast_attempted_at and its identity checkpoint
// in one transaction. Once a transaction exists, only a receipt for its hash
// confirms or reverts the operation. With only a hash the task observes; with
// the full signed transaction it may rebroadcast it in execute mode. When
// attempts run out, a submitted operation keeps its status, owner, and
// evidence, and a manual Retry continues the same transaction. A broadcast
// that may have happened without a reliable transaction identity is recorded
// as unknown and cannot be retried, and conflicting identity or evidence stops
// the task with the ledger intact.
package wallet
