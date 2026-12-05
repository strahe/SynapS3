// Package repository is the runtime SQL boundary: apart from database setup
// and migrations in internal/db, only this package runs SQL. Writes that must
// be atomic across repositories go through [Repositories.WithTx].
//
// Take row write locks with SELECT ... FOR NO KEY UPDATE, locking several rows
// in key order in one statement. Use FOR UPDATE only to block new rows that
// would reference the locked one, and never lock with an empty UPDATE.
//
// Values that may grow, such as reason codes, transfer methods, and S3 account
// roles, and product limits are validated here at the write boundary. Code
// here that decides from a persisted status or reason this build does not
// recognize must stop rather than proceed.
//
// A bun default tag makes an insert write DEFAULT in place of the field's
// zero value; where the zero value is meant, set the column with
// InsertQuery.Value.
package repository
