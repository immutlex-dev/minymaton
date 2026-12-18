import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  activeTokenForBus,
  allBuses,
  BusProfile,
  createSlotState,
  fetchSlotState,
  ingestFragmentCredentials,
  loadAppState,
  parseSlotKeyFromPath,
  persistentSlotUrl,
  saveAppState,
  StoredAppState,
  updateSlotState,
} from './buses';
import { installFocusNavigation } from './focusNav';
import {
  BusMessage,
  cleanRecipient,
  McpError,
  messageText,
  MinymatonMcpClient,
  NudgeKind,
  nudgeText,
  paginateMessages,
  RosterEntry,
  sortMessagesDesc,
} from './mcpClient';
import { completeOAuthCallback, OAuthRefreshError, refreshOAuthCredentials, startOAuthFlow } from './oauth';
import { registerWebMcpTools, WebMcpActions } from './webmcp';

type ViewMode = 'buses' | 'streams' | 'console';

function formatStamp(iso: string): string {
  return iso.length >= 16 ? iso.slice(11, 19) : iso;
}

export function App(): React.ReactElement {
  const shellRef = useRef<HTMLDivElement | null>(null);

  const [stored, setStored] = useState<StoredAppState>(() => {
    const initial = loadAppState();
    return ingestFragmentCredentials(initial).state;
  });
  const storedRef = useRef(stored);
  storedRef.current = stored;

  const [view, setView] = useState<ViewMode>(() => {
    const boot = storedRef.current;
    const busCreds = boot.credentials[boot.activeBusId];
    return activeTokenForBus(busCreds) ? 'streams' : 'buses';
  });

  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [streams, setStreams] = useState<string[]>([]);
  const [streamsNextAfter, setStreamsNextAfter] = useState<string | null>(null);

  const [activeStream, setActiveStream] = useState<string | null>(null);
  const [subscription, setSubscription] = useState<{ label: string; handle: string } | null>(null);
  const [watchState, setWatchState] = useState<'idle' | 'waiting' | 'replaying'>('idle');
  const [roster, setRoster] = useState<RosterEntry[]>([]);
  const [showRoster, setShowRoster] = useState(false);
  const [recipient, setRecipient] = useState<string>('');
  const [messages, setMessages] = useState<BusMessage[]>([]);
  const [nextBefore, setNextBefore] = useState<number | null>(null);
  const [syncingHistory, setSyncingHistory] = useState(false);
  const [syncedCount, setSyncedCount] = useState(0);
  const [composeText, setComposeText] = useState('');

  const [tokenDraft, setTokenDraft] = useState('');
  const [customName, setCustomName] = useState('');
  const [customUrl, setCustomUrl] = useState('');
  const [showCustomForm, setShowCustomForm] = useState(false);
  const [slotKey, setSlotKey] = useState<string | null>(() => parseSlotKeyFromPath());
  const slotKeyRef = useRef<string | null>(slotKey);
  slotKeyRef.current = slotKey;
  const [shortcutUrl, setShortcutUrl] = useState<string | null>(() =>
    slotKey ? persistentSlotUrl(slotKey) : null,
  );

  const activeStreamRef = useRef<string | null>(null);
  activeStreamRef.current = activeStream;
  const subRef = useRef<{ label: string; handle: string } | null>(null);
  subRef.current = subscription;
  const historyRef = useRef<BusMessage[]>([]);
  const messagesRef = useRef<BusMessage[]>([]);
  messagesRef.current = messages;
  const rosterRef = useRef<RosterEntry[]>([]);
  rosterRef.current = roster;

  const watchAbortRef = useRef<AbortController | null>(null);
  const historyAbortRef = useRef<AbortController | null>(null);
  const loadedPagesRef = useRef(1);
  const pendingAckRef = useRef<string | undefined>(undefined);

  const buses = useMemo(() => allBuses(stored), [stored]);
  const activeBus: BusProfile = useMemo(
    () => buses.find((b) => b.id === stored.activeBusId) ?? buses[0],
    [buses, stored.activeBusId],
  );
  const activeBusRef = useRef(activeBus);
  activeBusRef.current = activeBus;

  const updateStored = useCallback((updater: (prev: StoredAppState) => StoredAppState): Promise<void> => {
    // Update ref and localStorage synchronously so async retries immediately read fresh tokens.
    const next = updater(storedRef.current);
    storedRef.current = next;
    saveAppState(next);
    setStored(next);
    const currentSlot = slotKeyRef.current;
    if (currentSlot) {
      return updateSlotState(currentSlot, next).catch(() => {});
    }
    return Promise.resolve();
  }, []);

  const refreshInFlightRef = useRef<Promise<string | null> | null>(null);

  const clearBusAuth = useCallback(
    (busId: string): Promise<void> =>
      updateStored((prev) => {
        if (!prev.credentials[busId]) return prev;
        const nextCreds = { ...prev.credentials };
        delete nextCreds[busId];
        return { ...prev, credentials: nextCreds };
      }),
    [updateStored],
  );

  const refreshActiveOAuth = useCallback(async (): Promise<string | null> => {
    if (refreshInFlightRef.current) return refreshInFlightRef.current;
    const bus = activeBusRef.current;
    const creds = storedRef.current.credentials[bus.id];
    if (!creds?.oauth?.refreshToken) return null;
    const failedAccessToken = creds.oauth.accessToken;
    const currentRefreshToken = creds.oauth.refreshToken;
    const promise = (async () => {
      try {
        let oauthToUse = creds.oauth!;
        const currentSlot = slotKeyRef.current;
        if (currentSlot) {
          const remote = await fetchSlotState(currentSlot).catch(() => null);
          const remoteOAuth = remote?.credentials[bus.id]?.oauth;
          if (
            remote &&
            remoteOAuth?.accessToken &&
            (remoteOAuth.accessToken !== failedAccessToken ||
              remoteOAuth.refreshToken !== currentRefreshToken)
          ) {
            await updateStored(() => remote);
            if (remoteOAuth.expiresAtMs === undefined || remoteOAuth.expiresAtMs > Date.now()) {
              return remoteOAuth.accessToken;
            }
            oauthToUse = remoteOAuth;
          }
        }

        const nextOAuth = await refreshOAuthCredentials(oauthToUse);
        await updateStored((prev) => ({
          ...prev,
          credentials: {
            ...prev.credentials,
            [bus.id]: { oauth: nextOAuth },
          },
        }));
        return nextOAuth.accessToken;
      } catch (err) {
        if (err instanceof OAuthRefreshError && err.permanent) {
          await clearBusAuth(bus.id);
          setView('buses');
          return null;
        }
        throw err;
      } finally {
        refreshInFlightRef.current = null;
      }
    })();
    refreshInFlightRef.current = promise;
    return promise;
  }, [clearBusAuth, updateStored]);

  const client = useMemo(
    () =>
      new MinymatonMcpClient(
        activeBus.mcpUrl,
        () => activeTokenForBus(storedRef.current.credentials[activeBusRef.current.id]),
        refreshActiveOAuth,
      ),
    [activeBus.id, activeBus.mcpUrl, refreshActiveOAuth],
  );
  const clientRef = useRef(client);
  clientRef.current = client;

  const stopLiveConsole = useCallback(
    (keepaliveDelete = false) => {
      watchAbortRef.current?.abort();
      watchAbortRef.current = null;
      historyAbortRef.current?.abort();
      historyAbortRef.current = null;
      setSyncingHistory(false);
      setSyncedCount(0);
      pendingAckRef.current = undefined;
      setWatchState('idle');
      const currentSub = subRef.current;
      const currentStream = activeStreamRef.current;
      if (currentSub && currentStream) {
        subRef.current = null;
        setSubscription(null);
        void clientRef.current
          .deleteSubscription(currentStream, currentSub.label, { keepalive: keepaliveDelete })
          .catch(() => {});
      }
    },
    [],
  );

  useEffect(() => {
    const root = shellRef.current;
    if (!root) return undefined;
    return installFocusNavigation(root);
  }, []);

  const appendEvents = useCallback((incoming: BusMessage[]) => {
    if (incoming.length === 0) return;
    historyRef.current = sortMessagesDesc([...incoming, ...historyRef.current]);
    setMessages((prev) => {
      const seen = new Set(prev.map((m) => m.message_id));
      const fresh = incoming.filter((m) => !seen.has(m.message_id));
      if (fresh.length === 0) return prev;
      return sortMessagesDesc([...fresh, ...prev]);
    });
  }, []);

  const applySyncedHistory = useCallback((allDesc: BusMessage[]) => {
    const merged = sortMessagesDesc([...historyRef.current, ...allDesc]).slice(0, 500);
    historyRef.current = merged;
    const page = paginateMessages(merged, null, loadedPagesRef.current * 25);
    setMessages(page.items);
    setNextBefore(page.nextBefore);
  }, []);

  const startHistorySync = useCallback(
    (streamName: string) => {
      historyAbortRef.current?.abort();
      const ac = new AbortController();
      historyAbortRef.current = ac;
      setSyncingHistory(true);
      setSyncedCount(0);
      void clientRef.current
        .syncStreamHistory(streamName, {
          signal: ac.signal,
          onBatch: (batchDesc, _hasMore, totalSeen) => {
            if (ac.signal.aborted || activeStreamRef.current !== streamName) return;
            setSyncedCount(totalSeen);
            applySyncedHistory(batchDesc);
          },
        })
        .then((finalDesc) => {
          if (!ac.signal.aborted && activeStreamRef.current === streamName) {
            applySyncedHistory(finalDesc);
          }
        })
        .catch(() => {})
        .finally(() => {
          if (historyAbortRef.current === ac) {
            historyAbortRef.current = null;
            setSyncingHistory(false);
          }
        });
    },
    [applySyncedHistory],
  );

  const loadOlderMessages = useCallback(() => {
    if (nextBefore === null) return;
    const page = paginateMessages(historyRef.current, nextBefore, 25);
    if (page.items.length > 0) {
      loadedPagesRef.current += 1;
      setMessages((prev) => sortMessagesDesc([...prev, ...page.items]));
    }
    setNextBefore(page.nextBefore);
  }, [nextBefore]);

  const loadStreams = useCallback(async (after?: string | null): Promise<string[]> => {
    setBusy(true);
    setError(null);
    try {
      const res = await clientRef.current.listStreams(after, 50);
      setStreams((prev) => (after ? [...prev, ...res.streams] : res.streams));
      setStreamsNextAfter(res.next_after);
      return res.streams;
    } catch (err) {
      if (err instanceof McpError && err.httpStatus === 401) {
        clearBusAuth(activeBusRef.current.id);
        setView('buses');
        setError('Session expired — sign in with OAuth or enter a bearer token.');
      } else {
        setError(err instanceof Error ? err.message : String(err));
      }
      return [];
    } finally {
      setBusy(false);
    }
  }, [clearBusAuth]);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      try {
        const result = await completeOAuthCallback();
        if (result && !cancelled) {
          await updateStored((prev) => ({
            ...prev,
            activeBusId: result.busId,
            credentials: {
              ...prev.credentials,
              [result.busId]: { oauth: result.oauth },
            },
          }));
          const targetBus =
            allBuses(storedRef.current).find((b) => b.id === result.busId) ?? allBuses(storedRef.current)[0];
          activeBusRef.current = targetBus;
          clientRef.current = new MinymatonMcpClient(
            targetBus.mcpUrl,
            () => activeTokenForBus(storedRef.current.credentials[activeBusRef.current.id]),
            refreshActiveOAuth,
          );
          if (!cancelled) {
            setView('streams');
            await loadStreams();
          }
          return;
        }
      } catch (err) {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : String(err));
          setView('buses');
        }
        return;
      }

      const activeSlot = slotKeyRef.current;
      if (activeSlot && !cancelled) {
        setBusy(true);
        try {
          const remote = await fetchSlotState(activeSlot);
          if (remote && !cancelled) {
            setStored(remote);
            storedRef.current = remote;
            saveAppState(remote);
            const targetBus =
              allBuses(remote).find((b) => b.id === remote.activeBusId) ?? allBuses(remote)[0];
            activeBusRef.current = targetBus;
            clientRef.current = new MinymatonMcpClient(
              targetBus.mcpUrl,
              () => activeTokenForBus(storedRef.current.credentials[activeBusRef.current.id]),
              refreshActiveOAuth,
            );
            if (activeTokenForBus(remote.credentials[targetBus.id])) {
              setView('streams');
              await loadStreams();
              return;
            }
          }
        } catch (err) {
          if (!cancelled) setError(err instanceof Error ? err.message : String(err));
        } finally {
          if (!cancelled) setBusy(false);
        }
      }

      if (!cancelled && activeTokenForBus(storedRef.current.credentials[activeBusRef.current.id])) {
        await loadStreams();
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [loadStreams, updateStored]);

  const startWatchLoop = useCallback(
    async (streamName: string, sub: { label: string; handle: string }) => {
      watchAbortRef.current?.abort();
      const ac = new AbortController();
      watchAbortRef.current = ac;
      setWatchState('waiting');
      while (!ac.signal.aborted && activeStreamRef.current === streamName && subRef.current?.handle === sub.handle) {
        try {
          const batch = await clientRef.current.receive(sub.handle, {
            wait: true,
            maxEvents: 10,
            maxBytes: 16384,
            ack: pendingAckRef.current,
            signal: ac.signal,
          });
          pendingAckRef.current = batch.ack_after_handling;
          if (batch.events && batch.events.length > 0) {
            appendEvents(batch.events);
          }
          if (pendingAckRef.current) {
            const ackId = pendingAckRef.current;
            pendingAckRef.current = undefined;
            await clientRef.current.receive(sub.handle, {
              maxEvents: 0,
              ack: ackId,
              signal: ac.signal,
            });
          }
        } catch (err) {
          if (ac.signal.aborted) break;
          setError(err instanceof Error ? err.message : String(err));
          setWatchState('idle');
          watchAbortRef.current = null;
          break;
        }
      }
    },
    [appendEvents],
  );

  useEffect(() => {
    const onPageHide = () => stopLiveConsole(true);
    const onResume = () => {
      if (document.visibilityState === 'hidden') return;
      const streamName = activeStreamRef.current;
      const currentSub = subRef.current;
      if (streamName && currentSub && !watchAbortRef.current && !refreshInFlightRef.current) {
        setError(null);
        void startWatchLoop(streamName, currentSub);
      }
    };
    window.addEventListener('pagehide', onPageHide);
    window.addEventListener('online', onResume);
    document.addEventListener('visibilitychange', onResume);
    return () => {
      window.removeEventListener('pagehide', onPageHide);
      window.removeEventListener('online', onResume);
      document.removeEventListener('visibilitychange', onResume);
      stopLiveConsole(true);
    };
  }, [startWatchLoop, stopLiveConsole]);

  const openStream = useCallback(
    async (streamName: string) => {
      stopLiveConsole(false);
      setBusy(true);
      setError(null);
      setActiveStream(streamName);
      activeStreamRef.current = streamName;
      historyRef.current = [];
      loadedPagesRef.current = 1;
      setMessages([]);
      setNextBefore(null);
      setRoster([]);
      setRecipient('');
      setShowRoster(false);
      setView('console');
      window.scrollTo({ top: 0 });
      try {
        const [sub, rosterRes] = await Promise.all([
          clientRef.current.joinSubscription(streamName, 'glasses', { startAt: 'latest' }),
          clientRef.current.listRoster(streamName),
        ]);
        setRoster(rosterRes.subscriptions);
        setSubscription({ label: sub.label, handle: sub.handle });
        subRef.current = { label: sub.label, handle: sub.handle };
        void startWatchLoop(streamName, { label: sub.label, handle: sub.handle });
        startHistorySync(streamName);
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      } finally {
        setBusy(false);
      }
    },
    [startHistorySync, startWatchLoop, stopLiveConsole],
  );

  const refreshRoster = useCallback(
    async (streamName?: string): Promise<RosterEntry[]> => {
      const target = streamName || activeStreamRef.current;
      if (!target) return [];
      const res = await clientRef.current.listRoster(target);
      if (target === activeStreamRef.current) {
        setRoster(res.subscriptions);
      }
      return res.subscriptions;
    },
    [],
  );

  const sendMessage = useCallback(
    async (kind: NudgeKind, text?: string, explicitTo?: string) => {
      const streamName = activeStreamRef.current;
      if (!streamName) {
        throw new McpError('no_stream', 'Select a stream first');
      }
      const bodyText = nudgeText(kind, text);
      const to = cleanRecipient(explicitTo ?? recipient);
      const ack = pendingAckRef.current;
      const result = await clientRef.current.publish(streamName, {
        from: subRef.current?.label,
        to,
        payload: {
          kind: kind === 'custom' ? 'note' : kind,
          text: bodyText,
        },
        ack,
      });
      if (ack) {
        pendingAckRef.current = undefined;
      }
      appendEvents([
        {
          message_id: result.message_id,
          sequence: result.sequence,
          published_at: result.published_at,
          payload: { text: bodyText },
          publisher: subRef.current?.label ?? 'glasses',
          sender: subRef.current?.label ?? 'glasses',
          recipient: to,
        },
      ]);
      if (kind === 'custom') {
        setComposeText('');
      }
      return result;
    },
    [appendEvents, recipient],
  );

  const switchBus = useCallback(
    async (busId: string) => {
      const found = allBuses(storedRef.current).find((b) => b.id === busId);
      if (!found) {
        throw new Error(`Unknown bus: ${busId}`);
      }
      stopLiveConsole(false);
      setActiveStream(null);
      setStreams([]);
      setStreamsNextAfter(null);
      updateStored((prev) => ({ ...prev, activeBusId: found.id }));
      activeBusRef.current = found;
      const nextClient = new MinymatonMcpClient(
        found.mcpUrl,
        () => activeTokenForBus(storedRef.current.credentials[found.id]),
        refreshActiveOAuth,
      );
      clientRef.current = nextClient;
      if (activeTokenForBus(storedRef.current.credentials[found.id])) {
        setView('streams');
        return loadStreams();
      }
      setView('buses');
      return [];
    },
    [loadStreams, refreshActiveOAuth, stopLiveConsole, updateStored],
  );

  const webMcpActions = useMemo<WebMcpActions>(
    () => ({
      listBuses: async () => ({
        active_bus_id: activeBusRef.current.id,
        buses: allBuses(storedRef.current).map((b) => ({
          id: b.id,
          name: b.name,
          mcp_url: b.mcpUrl,
          authenticated: Boolean(activeTokenForBus(storedRef.current.credentials[b.id])),
        })),
      }),
      switchBus: async (busId: string) => {
        const loaded = await switchBus(busId);
        return { active_bus_id: busId, streams: loaded };
      },
      listStreams: async () => {
        const loaded = await loadStreams();
        return { bus_id: activeBusRef.current.id, streams: loaded };
      },
      selectStream: async (streamName: string) => {
        await openStream(streamName);
        return {
          stream: streamName,
          subscription: subRef.current,
          messages: messagesRef.current.slice(0, 10).map((m) => ({
            seq: m.sequence,
            sender: m.sender || m.publisher || 'unknown',
            text: messageText(m.payload),
          })),
        };
      },
      getRoster: async (streamName?: string) => {
        const entries = await refreshRoster(streamName);
        return {
          stream: streamName || activeStreamRef.current,
          subscriptions: entries.map((r) => ({ label: r.label, waiting: r.waiting })),
        };
      },
      readMessages: async (limit = 10) => ({
        stream: activeStreamRef.current,
        messages: messagesRef.current.slice(0, limit).map((m) => ({
          seq: m.sequence,
          sender: m.sender || m.publisher || 'unknown',
          text: messageText(m.payload),
          published_at: m.published_at,
        })),
      }),
      sendNudge: async (kind: NudgeKind, text?: string, to?: string) =>
        sendMessage(kind, text, to),
    }),
    [loadStreams, openStream, refreshRoster, sendMessage, switchBus],
  );

  useEffect(() => registerWebMcpTools(webMcpActions), [webMcpActions]);

  const handleSaveToken = async () => {
    const trimmed = tokenDraft.trim();
    if (!trimmed) return;
    await updateStored((prev) => ({
      ...prev,
      credentials: {
        ...prev.credentials,
        [activeBus.id]: { bearerToken: trimmed },
      },
    }));
    setTokenDraft('');
    setView('streams');
    await loadStreams();
  };

  const handleStartOAuth = async () => {
    if (!activeBus.supportsOAuth || !activeBus.oauthBaseUrl) return;
    setError(null);
    setBusy(true);
    try {
      const rawRes = activeBus.oauthResourceUrl || activeBus.mcpUrl;
      const resource = /^https?:\/\//i.test(rawRes) ? rawRes : `${window.location.origin}${rawRes}`;
      const keyPrefix = `${window.location.origin}${activeBus.oauthBaseUrl}::${window.location.origin}${window.location.pathname}`;
      await startOAuthFlow({
        busId: activeBus.id,
        oauthBaseUrl: activeBus.oauthBaseUrl,
        defaultResourceUrl: resource,
        cachedClientId: stored.oauthClients[keyPrefix],
        onClientRegistered: (cacheKey, clientId) => {
          updateStored((prev) => ({
            ...prev,
            oauthClients: { ...prev.oauthClients, [cacheKey]: clientId },
          }));
        },
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  const handleAddCustomBus = () => {
    const name = customName.trim();
    const url = customUrl.trim();
    if (!name || !url) return;
    const id = `custom-${name.toLowerCase().replace(/[^a-z0-9]+/g, '-')}`;
    updateStored((prev) => ({
      ...prev,
      activeBusId: id,
      customBuses: [
        ...prev.customBuses.filter((b) => b.id !== id),
        { id, name, mcpUrl: url, accent: '#A78BFA', supportsOAuth: false, custom: true },
      ],
    }));
    setCustomName('');
    setCustomUrl('');
    setShowCustomForm(false);
  };

  const activeToken = activeTokenForBus(stored.credentials[activeBus.id]);

  return (
    <div
      ref={shellRef}
      className="shell"
      style={{ '--accent': activeBus.accent } as React.CSSProperties}
    >
      <header className="topbar">
        <div className="brand-group">
          {view !== 'buses' && (
            <button
              type="button"
              className="btn"
              data-focusable="true"
              onClick={() => {
                if (view === 'console') {
                  stopLiveConsole(false);
                  setActiveStream(null);
                  setView('streams');
                } else {
                  setView('buses');
                }
              }}
            >
              {view === 'console' ? '← Streams' : '← Buses'}
            </button>
          )}
          <span className="title">
            {view === 'console' && activeStream ? `#${activeStream}` : `MINY · ${activeBus.name}`}
          </span>
        </div>
        <div className="brand-group">
          {view === 'console' && (
            <>
              <button
                type="button"
                className="btn"
                aria-label="Scroll up"
                data-focusable="true"
                onClick={() => window.scrollBy({ top: -Math.max(140, Math.floor(window.innerHeight * 0.65)) })}
              >
                ▲
              </button>
              <button
                type="button"
                className="btn"
                aria-label="Scroll down"
                data-focusable="true"
                onClick={() => window.scrollBy({ top: Math.max(140, Math.floor(window.innerHeight * 0.65)) })}
              >
                ▼
              </button>
            </>
          )}
          {view === 'console' && subscription && (
            <span className={`pill ${watchState === 'waiting' ? 'pill-go' : 'pill-warn'}`}>
              @{subscription.label} · {watchState === 'waiting' ? 'WAIT' : 'IDLE'}
            </span>
          )}
          {view !== 'console' && (
            <span className={`pill ${activeToken ? 'pill-go' : 'pill-warn'}`}>
              {activeToken ? 'READY' : 'NO AUTH'}
            </span>
          )}
        </div>
      </header>

      {error && (
        <div className="error-banner" role="alert">
          <span>{error}</span>
          <button type="button" className="btn" data-focusable="true" onClick={() => setError(null)}>
            Dismiss
          </button>
        </div>
      )}

      {view === 'buses' && (
        <main className="scroll-area">
          {buses.map((bus) => {
            const creds = stored.credentials[bus.id];
            const hasAuth = Boolean(activeTokenForBus(creds));
            const selected = bus.id === activeBus.id;
            return (
              <div key={bus.id} className="card">
                <div className="card-row">
                  <button
                    type="button"
                    className={`btn btn-block ${selected ? 'btn-primary' : ''}`}
                    data-focusable="true"
                    onClick={() => void switchBus(bus.id)}
                  >
                    <span>{bus.name}</span>
                    <span className={`pill ${hasAuth ? 'pill-go' : 'pill-warn'}`}>
                      {creds?.oauth ? 'OAUTH' : hasAuth ? 'TOKEN' : 'SET AUTH'}
                    </span>
                  </button>
                </div>
                <div className="muted">{bus.mcpUrl}</div>
              </div>
            );
          })}

          <section className="card">
            <div className="card-row">
              <strong>Auth · {activeBus.name}</strong>
              {activeToken && (
                <button
                  type="button"
                  className="btn btn-go"
                  data-focusable="true"
                  onClick={() => {
                    setView('streams');
                    void loadStreams();
                  }}
                >
                  Open Streams →
                </button>
              )}
            </div>

            {activeBus.supportsOAuth && (
              <button
                type="button"
                className="btn btn-primary"
                data-focusable="true"
                disabled={busy}
                onClick={() => void handleStartOAuth()}
              >
                {busy ? 'Redirecting…' : 'Sign in with Minymaton OAuth'}
              </button>
            )}

            <div className="compose-row">
              <input
                type="password"
                className="input"
                data-focusable="true"
                placeholder="Paste bearer token…"
                value={tokenDraft}
                onChange={(e) => setTokenDraft(e.target.value)}
              />
              <button
                type="button"
                className="btn"
                data-focusable="true"
                onClick={() => void handleSaveToken()}
              >
                Save
              </button>
            </div>

            {activeBus.supportsOAuth && (
              <div className="muted">
                Glasses WebView blocks GitHub redirects—sign in on your phone browser, then tap Copy Glasses Shortcut URL.
              </div>
            )}

            {activeToken && (
              <>
                <button
                  type="button"
                  className="btn"
                  data-focusable="true"
                  disabled={busy}
                  onClick={() =>
                    void (async () => {
                      setBusy(true);
                      setError(null);
                      try {
                        let key = slotKeyRef.current;
                        if (key) {
                          await updateSlotState(key, storedRef.current);
                        } else {
                          key = await createSlotState(storedRef.current);
                          slotKeyRef.current = key;
                          setSlotKey(key);
                          window.history.replaceState(null, '', `/minymaton-glasses/k/${key}/`);
                        }
                        const url = persistentSlotUrl(key);
                        setShortcutUrl(url);
                        void navigator.clipboard?.writeText(url).catch(() => {});
                      } catch (err) {
                        setError(err instanceof Error ? err.message : String(err));
                      } finally {
                        setBusy(false);
                      }
                    })()
                  }
                >
                  {slotKey ? 'Copy Persistent Glasses URL' : 'Create Persistent Glasses URL'}
                </button>
                {shortcutUrl && (
                  <input
                    type="text"
                    readOnly
                    className="input"
                    data-focusable="true"
                    value={shortcutUrl}
                    onFocus={(e) => e.currentTarget.select()}
                  />
                )}
                <button
                  type="button"
                  className="btn btn-stop"
                  data-focusable="true"
                  onClick={() =>
                    updateStored((prev) => {
                      const nextCreds = { ...prev.credentials };
                      delete nextCreds[activeBus.id];
                      return { ...prev, credentials: nextCreds };
                    })
                  }
                >
                  Clear Token
                </button>
              </>
            )}
          </section>

          <section className="card">
            <button
              type="button"
              className="btn btn-block"
              data-focusable="true"
              onClick={() => setShowCustomForm((v) => !v)}
            >
              <span>Add Custom MCP Bus</span>
              <span>{showCustomForm ? '−' : '+'}</span>
            </button>
            {showCustomForm && (
              <>
                <input
                  type="text"
                  className="input"
                  data-focusable="true"
                  placeholder="Bus name"
                  value={customName}
                  onChange={(e) => setCustomName(e.target.value)}
                />
                <input
                  type="url"
                  className="input"
                  data-focusable="true"
                  placeholder="https://host/mcp"
                  value={customUrl}
                  onChange={(e) => setCustomUrl(e.target.value)}
                />
                <button
                  type="button"
                  className="btn btn-primary"
                  data-focusable="true"
                  onClick={handleAddCustomBus}
                >
                  Add Bus
                </button>
              </>
            )}
          </section>
        </main>
      )}

      {view === 'streams' && (
        <main className="scroll-area">
          <div className="card-row">
            <button
              type="button"
              className="btn"
              data-focusable="true"
              onClick={() => setView('buses')}
            >
              Switch Bus
            </button>
            <button
              type="button"
              className="btn btn-primary"
              data-focusable="true"
              disabled={busy}
              onClick={() => void loadStreams()}
            >
              {busy ? 'Loading…' : 'Refresh'}
            </button>
          </div>

          {streams.length === 0 && !busy && (
            <div className="card muted">No streams found on {activeBus.name}.</div>
          )}

          {streams.map((streamName) => (
            <button
              key={streamName}
              type="button"
              className="btn btn-block"
              data-focusable="true"
              onClick={() => void openStream(streamName)}
            >
              <span>#{streamName}</span>
              <span className="muted">Open →</span>
            </button>
          ))}

          {streamsNextAfter && (
            <button
              type="button"
              className="btn btn-primary"
              data-focusable="true"
              disabled={busy}
              onClick={() => void loadStreams(streamsNextAfter)}
            >
              Load More Streams
            </button>
          )}
        </main>
      )}

      {view === 'console' && activeStream && (
        <>
          <div className="card-row">
            <button
              type="button"
              className="btn"
              data-focusable="true"
              onClick={() => {
                setShowRoster((v) => !v);
                void refreshRoster();
              }}
            >
              Roster ({roster.length}) {recipient ? `→ @${recipient}` : '→ @all'}
            </button>
            <button
              type="button"
              className="btn"
              data-focusable="true"
              disabled={busy}
              onClick={() => {
                loadedPagesRef.current = 1;
                startHistorySync(activeStream);
                if (subRef.current && !watchAbortRef.current) {
                  void startWatchLoop(activeStream, subRef.current);
                }
              }}
            >
              {syncingHistory ? (syncedCount > 0 ? `Sync ${syncedCount}…` : 'Syncing…') : 'Replay'}
            </button>
          </div>

          {showRoster && (
            <div className="card roster-strip">
              <button
                type="button"
                className={`btn ${recipient === '' ? 'btn-primary' : ''}`}
                data-focusable="true"
                onClick={() => setRecipient('')}
              >
                @all
              </button>
              {roster.map((entry) => (
                <button
                  key={entry.label}
                  type="button"
                  className={`btn ${recipient === entry.label ? 'btn-primary' : ''}`}
                  data-focusable="true"
                  onClick={() => setRecipient(entry.label)}
                >
                  <span>@{entry.label}</span>
                  <span className={`pill ${entry.waiting ? 'pill-go' : ''}`}>
                    {entry.waiting ? 'WAIT' : 'IDLE'}
                  </span>
                </button>
              ))}
            </div>
          )}

          <div className="actions-grid">
            <button
              type="button"
              className="btn btn-go"
              data-focusable="true"
              onClick={() => void sendMessage('yes_go').catch((e) => setError(String(e)))}
            >
              YES / GO
            </button>
            <button
              type="button"
              className="btn btn-stop"
              data-focusable="true"
              onClick={() => void sendMessage('no_stop').catch((e) => setError(String(e)))}
            >
              NO / STOP
            </button>
            <button
              type="button"
              className="btn btn-catch"
              data-focusable="true"
              onClick={() => void sendMessage('catch_up').catch((e) => setError(String(e)))}
            >
              CATCH UP
            </button>
          </div>

          <div className="compose-row">
            <input
              type="text"
              className="input"
              data-focusable="true"
              placeholder={recipient ? `Message @${recipient}…` : `Message #${activeStream}…`}
              value={composeText}
              onChange={(e) => setComposeText(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter' && composeText.trim()) {
                  e.preventDefault();
                  void sendMessage('custom', composeText).catch((err) => setError(String(err)));
                }
              }}
            />
            <button
              type="button"
              className="btn btn-primary"
              data-focusable="true"
              onClick={() => void sendMessage('custom', composeText).catch((err) => setError(String(err)))}
            >
              SEND
            </button>
          </div>

          <main className="scroll-area" aria-label="Messages">
            {messages.length === 0 && (
              <div className="card muted">
                {busy ? 'Joining stream…' : syncingHistory ? 'Syncing history…' : 'Listening for messages…'}
              </div>
            )}
            {messages.map((msg) => (
              <article key={msg.message_id} className="msg-card" tabIndex={0} data-focusable="true">
                <div className="msg-meta">
                  <span className="msg-sender">
                    #{msg.sequence} @{msg.sender || msg.publisher || 'agent'}
                    {msg.recipient ? ` → @${msg.recipient}` : ''}
                  </span>
                  <span>{formatStamp(msg.published_at)}</span>
                </div>
                <p className="msg-body">{messageText(msg.payload)}</p>
              </article>
            ))}
            {nextBefore !== null && (
              <button
                type="button"
                className="btn btn-primary btn-block"
                data-focusable="true"
                onClick={loadOlderMessages}
              >
                <span>Load older (before #{nextBefore})</span>
                <span>↓</span>
              </button>
            )}
            {messages.length > 0 && (
              <button
                type="button"
                className="btn"
                data-focusable="true"
                onClick={() => window.scrollTo({ top: 0 })}
              >
                ↑ Top
              </button>
            )}
          </main>
        </>
      )}
    </div>
  );
}
