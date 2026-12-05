// Package migrations holds the database schema as embedded SQL migrations.
//
// Name files YYYYMMDDNN_name.tx.up.sql and .tx.down.sql; the .tx infix runs
// each in one transaction. A released migration is never edited: change the
// schema by adding a migration. Migrations only move forward: every down
// migration raises an error. Runtime models never generate DDL. Rerunning a
// migration that already completed must change nothing.
//
// A CHECK states only facts that never change: required values, fixed
// formats, JSON shapes, and closed lifecycle states with their evidence.
// Timestamp columns have no default. State that other rows can derive gets no
// column; a snapshot is stored only when the value at that time is itself a
// business fact.
//
// Every foreign key is ON UPDATE RESTRICT ON DELETE RESTRICT, except that
// multipart parts and observability data set states cascade with their
// parent. A redundant identity column on a current-state row is guarded by a
// composite foreign key. Historical ledgers record content and copies by
// value, without foreign keys, so they outlive the rows they describe. Every
// foreign key has a selective index on its leading column.
package migrations
