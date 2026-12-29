// Package transfer moves a copy's bytes to its provider. Ingress and
// cache_restore copies store from the local cache; peer_pull copies pull from
// a readable committed copy. Without one, a replacement target or a retry
// falls back to the cache and other copies wait; without the cache too, the
// replacement target fails and the retry waits. A provider-reported pull
// failure can fall back to the cache while the target accepts writes.
//
// Store verifies the cached bytes' SHA-256 and PieceCID and uploads them under
// one cache read hold. Store and pull complete only when the provider reports
// the piece Ready. A store session is bound to the provider URL it was created
// on: after the provider moves, only Ready from the new URL completes it, and
// an unreachable old URL does not prove the session is gone.
package transfer
