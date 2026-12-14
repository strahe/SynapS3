// The dialog pre-selects what the running server applies to a bucket created
// without a choice.
export function initialBucketEncryption(runtimeDefault: boolean | undefined) {
  return runtimeDefault ?? false
}

// Undefined leaves the choice to the server, which applies its default.
export function requestedBucketEncryption(choice: boolean | null, runtimeDefault: boolean | undefined) {
  return choice ?? runtimeDefault
}

export function bucketEncryptionLabel(encrypted: boolean) {
  return encrypted ? 'Encrypted' : 'Not encrypted'
}

export function bucketEncryptionChoiceNote(encrypted: boolean) {
  return encrypted
    ? "Objects sent to storage providers are encrypted; only the Filecoin private key can decrypt them. This can't be changed later."
    : "This can't be changed later."
}

export function bucketEncryptionWarningTitle() {
  return 'Objects will be public'
}

export function bucketEncryptionWarning() {
  return "Anyone can download this bucket's objects from its storage providers, whatever the bucket's permissions."
}
