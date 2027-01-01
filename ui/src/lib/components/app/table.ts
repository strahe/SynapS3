export const tableHeaderRowClassName = 'bg-muted/50 hover:bg-muted/50'

const rowControls =
  'a, button, input, select, textarea, label, details, [role="button"], [role="menuitem"], [role="checkbox"]'

export function rowClick(open: () => void) {
  return (event: MouseEvent) => {
    const { target, currentTarget } = event
    if (!(target instanceof Element) || !(currentTarget instanceof Element) || !currentTarget.contains(target)) return
    if (event.defaultPrevented || target.closest(rowControls) || window.getSelection()?.toString()) return
    open()
  }
}
