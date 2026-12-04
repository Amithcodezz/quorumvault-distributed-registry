import { useCallback, useEffect, useRef, useState } from 'react';
import { api, getWebSocketUrl } from '../api';
import type {
  ClusterEvent,
  ClusterOverview,
  FullClusterPayload,
  RegistryEntry,
  ReplicationStatusResponse,
} from '../types';

export type ConnectionState = 'connecting' | 'connected' | 'reconnecting' | 'disconnected';

interface UseClusterSocketResult {
  overview: ClusterOverview | null;
  registry: RegistryEntry[];
  replication: ReplicationStatusResponse | null;
  events: ClusterEvent[];
  connectionState: ConnectionState;
  lastUpdatedAt: string | null;
  error: string | null;
  refreshNow: () => Promise<void>;
}

export function useClusterSocket(): UseClusterSocketResult {
  const [overview, setOverview] = useState<ClusterOverview | null>(null);
  const [registry, setRegistry] = useState<RegistryEntry[]>([]);
  const [replication, setReplication] = useState<ReplicationStatusResponse | null>(null);
  const [events, setEvents] = useState<ClusterEvent[]>([]);
  const [connectionState, setConnectionState] = useState<ConnectionState>('connecting');
  const [lastUpdatedAt, setLastUpdatedAt] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const wsRef = useRef<WebSocket | null>(null);
  const reconnectTimerRef = useRef<number | null>(null);
  const pingTimerRef = useRef<number | null>(null);
  const attemptRef = useRef(0);
  const unmountedRef = useRef(false);

  const applyPayload = useCallback((payload: FullClusterPayload) => {
    setOverview(payload.overview);
    setRegistry(payload.registry.entries);
    setReplication(payload.replication);
    setEvents(payload.events.events);
    setLastUpdatedAt(new Date().toISOString());
    setError(null);
  }, []);

  const refreshNow = useCallback(async () => {
    try {
      const [ov, reg, rep, ev] = await Promise.all([
        api.getOverview(),
        api.listRegistry(),
        api.getReplication(),
        api.getEvents(100),
      ]);
      setOverview(ov);
      setRegistry(reg.entries);
      setReplication(rep);
      setEvents(ev.events);
      setLastUpdatedAt(new Date().toISOString());
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to fetch cluster state from backend');
    }
  }, []);

  useEffect(() => {
    unmountedRef.current = false;

    const connect = () => {
      if (unmountedRef.current) return;

      setConnectionState(attemptRef.current > 0 ? 'reconnecting' : 'connecting');
      const ws = new WebSocket(getWebSocketUrl());
      wsRef.current = ws;

      ws.onopen = () => {
        if (unmountedRef.current) {
          ws.close();
          return;
        }
        attemptRef.current = 0;
        setConnectionState('connected');
        setError(null);

        if (pingTimerRef.current) window.clearInterval(pingTimerRef.current);
        pingTimerRef.current = window.setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send('ping');
          }
        }, 15000);
      };

      ws.onmessage = (event) => {
        try {
          const data = JSON.parse(event.data);
          if (data?.type === 'pong') return;
          if (data?.overview && data?.registry && data?.replication && data?.events) {
            applyPayload(data as FullClusterPayload);
          }
        } catch {
          // Ignore malformed keepalive frames
        }
      };

      ws.onerror = () => {
        setError('WebSocket connection error — attempting reconnect');
      };

      ws.onclose = () => {
        if (pingTimerRef.current) {
          window.clearInterval(pingTimerRef.current);
          pingTimerRef.current = null;
        }
        if (unmountedRef.current) return;

        attemptRef.current += 1;
        setConnectionState('reconnecting');
        const delayMs = Math.min(5000, 500 * Math.pow(1.6, attemptRef.current));
        reconnectTimerRef.current = window.setTimeout(connect, delayMs);
      };
    };

    void refreshNow();
    connect();

    return () => {
      unmountedRef.current = true;
      if (reconnectTimerRef.current) window.clearTimeout(reconnectTimerRef.current);
      if (pingTimerRef.current) window.clearInterval(pingTimerRef.current);
      if (wsRef.current) {
        wsRef.current.close();
        wsRef.current = null;
      }
    };
  }, [applyPayload, refreshNow]);

  return {
    overview,
    registry,
    replication,
    events,
    connectionState,
    lastUpdatedAt,
    error,
    refreshNow,
  };
}
