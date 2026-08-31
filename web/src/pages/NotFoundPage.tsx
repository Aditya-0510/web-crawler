import { Link } from 'react-router-dom';

import { EmptyState } from '@/components/States';

export function NotFoundPage() {
  return (
    <EmptyState
      title="Page not found"
      description="That route does not exist in the console."
      action={
        <Link to="/" className="btn-primary">
          Back to dashboard
        </Link>
      }
    />
  );
}
