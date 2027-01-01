import {
  DashboardSquare01Icon,
  Database01Icon,
  HierarchySquare01Icon,
  Key01Icon,
  Layers01Icon,
  Settings01Icon,
  Task01Icon,
  Wallet01Icon,
} from '@hugeicons/core-free-icons'

export const pages = [
  {
    href: '/',
    label: 'Overview',
    icon: DashboardSquare01Icon,
    load: () => import('@/features/overview/OverviewPage.svelte'),
  },
  {
    href: '/buckets',
    label: 'Buckets',
    icon: Database01Icon,
    load: () => import('@/features/buckets/BucketsPage.svelte'),
  },
  {
    href: '/storage-topology',
    label: 'Storage',
    icon: HierarchySquare01Icon,
    load: () => import('@/features/storage/StoragePage.svelte'),
  },
  {
    href: '/commit-batches',
    label: 'Batches',
    icon: Layers01Icon,
    load: () => import('@/features/batches/BatchesPage.svelte'),
  },
  { href: '/tasks', label: 'Tasks', icon: Task01Icon, load: () => import('@/features/tasks/TasksPage.svelte') },
  { href: '/wallet', label: 'Wallet', icon: Wallet01Icon, load: () => import('@/features/wallet/WalletPage.svelte') },
  { href: '/s3-users', label: 'S3 users', icon: Key01Icon, load: () => import('@/features/users/UsersPage.svelte') },
  {
    href: '/settings',
    label: 'Settings',
    icon: Settings01Icon,
    load: () => import('@/features/settings/SettingsPage.svelte'),
  },
]

const loadBucket = () => import('@/features/buckets/BucketPage.svelte')

export function pageLoader(path: string, bucket: string) {
  return bucket ? loadBucket : pages.find((page) => page.href === path)?.load
}
