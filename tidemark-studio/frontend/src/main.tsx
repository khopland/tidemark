import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { RouterProvider } from '@tanstack/react-router';
import { Toaster } from 'sonner';
import { AppProvider, useAppContext } from '@/lib/app-context';
import { createStudioRouter } from './router';
import './index.css';

const router = createStudioRouter();
const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: 1, refetchOnWindowFocus: false } },
});
// Outlives the pages that show it
queryClient.setQueryDefaults(['trend'], { gcTime: Infinity });

function ThemedToaster() {
  return <Toaster theme={useAppContext().theme} position="bottom-right" richColors closeButton />;
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <AppProvider>
        <RouterProvider router={router} />
        <ThemedToaster />
      </AppProvider>
    </QueryClientProvider>
  </StrictMode>,
);
