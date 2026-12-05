// Package providerbenchmark records provider upload speed tests. A test never
// changes a provider's health signals. A retest on the same service URL keeps
// the previous result until it settles; a new URL starts with none. Only the
// task holding a test writes its result.
package providerbenchmark
