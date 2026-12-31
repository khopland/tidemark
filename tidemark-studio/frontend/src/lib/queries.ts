import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { toast } from 'sonner';
import { api } from '@/api/client';
import type { ActionResult, Params } from '@/api/types';
import { useAppContext } from './app-context';
import { addSample, type Sample } from './trend';

const TREND = ['trend'];

export function useOverview() {
  const { refresh } = useAppContext();
  const client = useQueryClient();
  return useQuery({
    queryKey: ['overview'],
    queryFn: async () => {
      const overview = await api.overview();
      client.setQueryData<Sample[]>(TREND, (earlier) => addSample(earlier, overview));
      return overview;
    },
    refetchInterval: refresh,
  });
}

/** What the overviews since Studio was opened looked like. */
export function useTrend(): Sample[] {
  return useQuery<Sample[]>({ queryKey: TREND, queryFn: () => [], enabled: false, gcTime: Infinity }).data ?? [];
}

/** A list that belongs to one feed. It is asked for again as often as the overview, for as long as it is shown. */
export function useOfFeed<T>(feed: string, what: string, load: (feed: string) => Promise<T>) {
  const { refresh } = useAppContext();
  return useQuery({ queryKey: ['feed', feed, what], queryFn: () => load(feed), refetchInterval: refresh });
}

export interface Action {
  feed: string;
  action: string;
  params?: Params;
  /** What to say when it is done. An action that did nothing gives a warning. */
  done: (result: ActionResult) => string | { warning: string };
}

export function useAction() {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ feed, action, params }: Action) => api.act(feed, action, params),
    onSuccess: (result, { done }) => {
      const message = done(result);
      if (typeof message === 'string') toast.success(message);
      else toast.warning(message.warning);
    },
    onError: (error) => toast.error(error.message),
    onSettled: (_result, _error, { feed }) =>
      Promise.all([
        client.invalidateQueries({ queryKey: ['overview'] }),
        client.invalidateQueries({ queryKey: ['feed', feed] }),
      ]),
  });
}
