<script lang="ts">
  import {
    ComputerIcon,
    HardDriveIcon,
    Logout01Icon,
    Moon01Icon,
    SidebarLeftIcon,
    Sun01Icon,
  } from '@hugeicons/core-free-icons'
  import { HugeiconsIcon } from '@hugeicons/svelte'
  import { normalizeThemePreference, type ThemePreference } from '@/lib/theme'
  import * as DropdownMenu from '$lib/components/ui/dropdown-menu/index.js'
  import * as Sidebar from '$lib/components/ui/sidebar/index.js'
  import { pages } from './pages'
  import { route } from './router.svelte'

  let {
    setup,
    username,
    logout,
    signingOut,
    preference,
    changeTheme,
  }: {
    setup: boolean
    username: string
    logout: () => void
    signingOut: boolean
    preference: ThemePreference
    changeTheme: (value: ThemePreference) => void
  } = $props()
  const sidebar = Sidebar.useSidebar()
  const themes = {
    system: { label: 'System', icon: ComputerIcon },
    dark: { label: 'Dark', icon: Moon01Icon },
    light: { label: 'Light', icon: Sun01Icon },
  }
  const active = $derived(themes[preference])
  const collapsed = $derived(!sidebar.isMobile && sidebar.state === 'collapsed')
  const logoLabel = $derived(collapsed ? 'Expand sidebar' : 'SynapS3')

  function closeMobile() {
    if (sidebar.isMobile) sidebar.setOpenMobile(false)
  }

  function handleLogo(event: MouseEvent) {
    if (collapsed) {
      event.preventDefault()
      sidebar.toggle()
    } else closeMobile()
  }

  function selectTheme(value: string) {
    changeTheme(normalizeThemePreference(value))
    closeMobile()
  }
</script>

<Sidebar.Root collapsible="icon">
  <Sidebar.Header class="h-16 justify-center">
    <div class="flex items-center gap-2">
      <Sidebar.Menu class="min-w-0 flex-1">
        <Sidebar.MenuItem>
          <Sidebar.MenuButton size="lg" tooltipContent={logoLabel}>
            {#snippet child({ props })}
              <a {...props} href="/" aria-label={logoLabel} onclick={handleLogo}>
                <span
                  class="flex size-8 shrink-0 items-center justify-center rounded-md bg-sidebar-primary text-sidebar-primary-foreground"
                >
                  <HugeiconsIcon
                    icon={collapsed ? SidebarLeftIcon : HardDriveIcon}
                    size={16}
                    strokeWidth={2}
                    aria-hidden="true"
                  />
                </span>
                <span class="truncate font-semibold group-data-[collapsible=icon]:hidden">SynapS3</span>
              </a>
            {/snippet}
          </Sidebar.MenuButton>
        </Sidebar.MenuItem>
      </Sidebar.Menu>
      <Sidebar.Trigger class="shrink-0 group-data-[collapsible=icon]:hidden" />
    </div>
  </Sidebar.Header>
  <Sidebar.Content>
    <nav aria-label="Dashboard">
      <Sidebar.Menu class="p-2">
        {#each pages as item (item.href)}
          {#if !setup || item.href === '/settings'}
            <Sidebar.MenuItem>
              <Sidebar.MenuButton
                isActive={route.pathname === item.href || (item.href === '/buckets' && !!route.bucket)}
                tooltipContent={item.label}
              >
                {#snippet child({ props })}
                  <a
                    {...props}
                    href={item.href}
                    onclick={closeMobile}
                    aria-label={item.label}
                    aria-current={route.pathname === item.href ? 'page' : undefined}
                  >
                    <HugeiconsIcon icon={item.icon} strokeWidth={2} aria-hidden="true" />
                    <span class="group-data-[collapsible=icon]:hidden">{item.label}</span>
                  </a>
                {/snippet}
              </Sidebar.MenuButton>
            </Sidebar.MenuItem>
          {/if}
        {/each}
      </Sidebar.Menu>
    </nav>
  </Sidebar.Content>
  <Sidebar.Footer>
    <Sidebar.Menu>
      <Sidebar.MenuItem>
        <Sidebar.MenuButton
          tooltipContent={'Sign out ' + username}
          aria-label={'Sign out ' + username}
          aria-disabled={signingOut}
          onclick={logout}
        >
          <HugeiconsIcon icon={Logout01Icon} strokeWidth={2} aria-hidden="true" />
          <span class="group-data-[collapsible=icon]:hidden">Sign out</span>
          <span class="ml-auto min-w-0 truncate text-muted-foreground group-data-[collapsible=icon]:hidden">
            {username}
          </span>
        </Sidebar.MenuButton>
      </Sidebar.MenuItem>
      <Sidebar.MenuItem>
        <DropdownMenu.Root>
          <DropdownMenu.Trigger>
            {#snippet child({ props })}
              <Sidebar.MenuButton
                {...props}
                tooltipContent={'Theme: ' + active.label}
                aria-label={'Theme: ' + active.label}
              >
                <HugeiconsIcon icon={active.icon} strokeWidth={2} aria-hidden="true" />
                <span class="group-data-[collapsible=icon]:hidden">Theme: {active.label}</span>
              </Sidebar.MenuButton>
            {/snippet}
          </DropdownMenu.Trigger>
          <DropdownMenu.Content side={sidebar.isMobile ? 'top' : 'right'} align="end" class="w-40">
            <DropdownMenu.RadioGroup value={preference} onValueChange={selectTheme}>
              {#each Object.entries(themes) as [key, option] (key)}
                <DropdownMenu.RadioItem value={key} closeOnSelect>
                  <HugeiconsIcon icon={option.icon} strokeWidth={2} aria-hidden="true" />
                  {option.label}
                </DropdownMenu.RadioItem>
              {/each}
            </DropdownMenu.RadioGroup>
          </DropdownMenu.Content>
        </DropdownMenu.Root>
      </Sidebar.MenuItem>
    </Sidebar.Menu>
  </Sidebar.Footer>
  <Sidebar.Rail />
</Sidebar.Root>
