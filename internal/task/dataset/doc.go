// Package dataset creates and retires data set generations. A random client
// data set ID is recorded on the generation in the transaction that admits the
// first create request, and a generation is created only under that ID, never
// by adopting a data set the provider already has. A generation becomes ready
// in one transaction that records its creation evidence and publishes
// DataSetReady. Bucket provisioning ends a generation whose create task failed
// because the provider refused the request, when it plans that slot again.
// Nothing else abandons a generation automatically: after its create task
// fails, an operator retries the task or replaces the provider, and giving a
// generation up locally does not prove the remote service is gone.
package dataset
