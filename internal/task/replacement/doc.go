// Package replacement coordinates moving a replica slot to a new provider.
// The coordinator counts retries per dependency in its checkpoint, writing the
// count with the successor round in one transaction; dependency retries spend
// none of its own attempts. An item whose dependency exhausts its retries or
// cannot retry moves to attention while the others continue. Once no item is
// pending, any item in attention fails the replacement. A manual Retry resets
// the counts and returns attention items to pending. Activation does not wait
// for writes on the source.
package replacement
