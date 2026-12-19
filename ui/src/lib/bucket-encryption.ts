export function bucketEncryptionChoice(choice: boolean | null, runtimeDefault: boolean | undefined) {
  return choice ?? runtimeDefault
}

export function bucketEncryptionLabel(encrypted: boolean) {
  return encrypted ? 'Encrypted' : 'Not encrypted'
}

export function bucketEncryptionChoiceNote(encrypted: boolean) {
  return encrypted
    ? "Objects sent to storage providers are encrypted. Keep a backup of your Filecoin private key to read them. This can't be changed later."
    : "This can't be changed later."
}

export function bucketEncryptionWarningTitle() {
  return 'Objects sent to Filecoin will be public'
}

export function bucketEncryptionWarning() {
  return "Anyone can download these objects from storage providers, regardless of the bucket's permissions."
}
