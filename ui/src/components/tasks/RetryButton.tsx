import { AlertTriangle, Loader2, RotateCcw } from 'lucide-react'
import { useId } from 'react'
import { Banner } from '@/components/app/Banner'
import { Button } from '@/components/ui/button'
import { useRetryTask } from '@/hooks/queries'
import { taskRetryErrorMessage } from '@/lib/tasks'

export function RetryWarning({ id, message }: { id: string; message: string }) {
  return (
    <Banner tone="warning" icon={AlertTriangle} className="max-w-sm whitespace-normal">
      <span id={id}>{message}</span>
    </Banner>
  )
}

export function RetryButton({
  taskID,
  warning,
  describedBy,
  pending = false,
  disabled = false,
  onRetry,
}: {
  taskID: number | null | undefined
  warning?: string
  describedBy?: string
  pending?: boolean
  disabled?: boolean
  onRetry?: (id: number) => void
}) {
  const retry = useRetryTask()
  const warningID = useId()
  if (taskID == null) return null
  const busy = pending || retry.isPending
  return (
    <div className="inline-flex max-w-full flex-col items-start gap-1">
      {warning && <RetryWarning id={warningID} message={warning} />}
      <Button
        type="button"
        variant="outline"
        size="sm"
        aria-describedby={warning ? warningID : describedBy}
        disabled={disabled || busy}
        onClick={() => (onRetry ? onRetry(taskID) : retry.mutate(taskID))}
      >
        {busy ? <Loader2 data-icon="inline-start" className="animate-spin" /> : <RotateCcw data-icon="inline-start" />}
        Retry
      </Button>
      {retry.error && (
        <span role="alert" className="text-xs text-destructive">
          {taskRetryErrorMessage(retry.error)}
        </span>
      )}
    </div>
  )
}
