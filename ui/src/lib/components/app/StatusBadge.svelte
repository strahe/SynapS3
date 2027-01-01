<script lang="ts" module>
  import type { StatusTone } from '@/lib/status'

  const toneClasses: Record<StatusTone, string> = {
    success: 'bg-status-success/10 text-status-success',
    info: 'bg-status-info/10 text-status-info',
    warning: 'bg-status-warning/10 text-status-warning',
    danger: '',
    neutral: '',
  }
</script>

<script lang="ts">
  import type { ComponentProps } from 'svelte'
  import { Badge } from '$lib/components/ui/badge/index.js'
  import { cn } from '$lib/utils'

  let {
    tone = 'neutral',
    class: className,
    ...props
  }: Omit<ComponentProps<typeof Badge>, 'variant' | 'ref' | 'href'> & { tone?: StatusTone } = $props()
</script>

<Badge
  variant={tone === 'danger' ? 'destructive' : tone === 'neutral' ? 'outline' : 'secondary'}
  class={cn(toneClasses[tone], className)}
  {...props}
/>
