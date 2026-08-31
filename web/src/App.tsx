import { Navigate, Route, Routes } from 'react-router-dom';

import { AppLayout } from '@/layouts/AppLayout';
import { CrawlDetailsPage } from '@/pages/CrawlDetailsPage';
import { CrawlsPage } from '@/pages/CrawlsPage';
import { CreateCrawlPage } from '@/pages/CreateCrawlPage';
import { DashboardPage } from '@/pages/DashboardPage';
import { JobsPage } from '@/pages/JobsPage';
import { NotFoundPage } from '@/pages/NotFoundPage';
import { SearchPage } from '@/pages/SearchPage';
import { WorkersPage } from '@/pages/WorkersPage';

export function App() {
  return (
    <Routes>
      <Route element={<AppLayout />}>
        <Route index element={<DashboardPage />} />
        <Route path="crawls" element={<CrawlsPage />} />
        <Route path="crawls/new" element={<CreateCrawlPage />} />
        <Route path="crawls/:id" element={<CrawlDetailsPage />} />
        <Route path="workers" element={<WorkersPage />} />
        <Route path="jobs" element={<JobsPage />} />
        <Route path="search" element={<SearchPage />} />
        <Route path="dashboard" element={<Navigate to="/" replace />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}
