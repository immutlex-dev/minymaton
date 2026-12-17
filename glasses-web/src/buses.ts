export type OAuthCredentials = {
  clientId: string;
  tokenEndpoint: string;
  resource: string;
  accessToken: string;
  refreshToken?: string;
  expiresAtMs?: number;
};

export type BusProfile = {
  id: string;
  name: string;
  mcpUrl: string;
  accent: string;
  supportsOAuth: boolean;
  oauthBaseUrl?: string;
  oauthResourceUrl?: string;
  custom?: boolean;
};

export type BusCredentials = {
  bearerToken?: string;
  oauth?: OAuthCredentials;
};

export type StoredAppState = {
  activeBusId: string;
  customBuses: BusProfile[];
  credentials: Record<string, BusCredentials>;
  oauthClients: Record<string, string>;
};

const STORAGE_KEY = 'minymaton_glasses_state';

export const BUILTIN_BUSES: BusProfile[] = [
  {
    id: 'default',
    name: 'Minymaton Server',
    mcpUrl: '/minymaton/mcp',
    accent: '#2DD4BF',
    supportsOAuth: true,
    oauthBaseUrl: '/minymaton',
    oauthResourceUrl: '/minymaton/mcp',
  },
];

export function resolveUrl(pathOrUrl: string, origin = window.location.origin): string {
  if (/^https?:\/\//i.test(pathOrUrl)) {
    return pathOrUrl;
  }
  return new URL(pathOrUrl, origin).toString();
}

export function loadAppState(): StoredAppState {
  const empty: StoredAppState = {
    activeBusId: 'default',
    customBuses: [],
    credentials: {},
    oauthClients: {},
  };
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) return empty;
    const parsed = JSON.parse(raw) as Partial<StoredAppState>;
    return {
      activeBusId: typeof parsed.activeBusId === 'string' ? parsed.activeBusId : 'default',
      customBuses: Array.isArray(parsed.customBuses) ? parsed.customBuses : [],
      credentials: parsed.credentials && typeof parsed.credentials === 'object' ? parsed.credentials : {},
      oauthClients: parsed.oauthClients && typeof parsed.oauthClients === 'object' ? parsed.oauthClients : {},
    };
  } catch {
    return empty;
  }
}

export function saveAppState(state: StoredAppState): void {
  try {
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
  } catch {
    // Ignore storage quota/incognito errors on wearable WebViews.
  }
}

export function allBuses(state: StoredAppState): BusProfile[] {
  return [...BUILTIN_BUSES, ...state.customBuses];
}

export function activeTokenForBus(creds: BusCredentials | undefined): string | null {
  if (!creds) return null;
  if (creds.oauth?.accessToken) return creds.oauth.accessToken;
  if (creds.bearerToken) return creds.bearerToken;
  return null;
}

export function ingestFragmentCredentials(state: StoredAppState): {
  state: StoredAppState;
  changed: boolean;
} {
  const rawHash = window.location.hash;
  if (!rawHash || rawHash.length <= 1) {
    return { state, changed: false };
  }
  const params = new URLSearchParams(rawHash.slice(1));
  let changed = false;
  const next: StoredAppState = {
    ...state,
    customBuses: [...state.customBuses],
    credentials: { ...state.credentials },
    oauthClients: { ...state.oauthClients },
  };

  const customMcp = params.get('mcp')?.trim();
  let targetBus = params.get('bus')?.trim() || '';
  if (customMcp) {
    const id = targetBus || 'custom-url';
    const existing = next.customBuses.find((b) => b.id === id);
    const profile: BusProfile = {
      id,
      name: params.get('name')?.trim() || 'Custom Bus',
      mcpUrl: customMcp,
      accent: '#A78BFA',
      supportsOAuth: false,
      custom: true,
    };
    if (existing) {
      Object.assign(existing, profile);
    } else {
      next.customBuses.push(profile);
    }
    targetBus = id;
    next.activeBusId = id;
    changed = true;
  }

  const singleToken = params.get('token')?.trim();
  if (singleToken) {
    const busId = targetBus || next.activeBusId || 'default';
    next.credentials[busId] = {
      ...next.credentials[busId],
      bearerToken: singleToken,
    };
    next.activeBusId = busId;
    changed = true;
  }

  for (const builtin of BUILTIN_BUSES) {
    const tok = params.get(builtin.id)?.trim();
    if (tok) {
      next.credentials[builtin.id] = {
        ...next.credentials[builtin.id],
        bearerToken: tok,
      };
      changed = true;
    }
  }

  if (targetBus && !singleToken && !customMcp) {
    next.activeBusId = targetBus;
    changed = true;
  }

  if (changed) {
    saveAppState(next);
    window.history.replaceState(null, '', window.location.pathname + window.location.search);
  }
  return { state: next, changed };
}

const SLOT_KEY_PATTERN = /\/k\/([A-Za-z0-9_-]{32,128})\/?$/;

export function parseSlotKeyFromPath(pathname = window.location.pathname): string | null {
  const match = SLOT_KEY_PATTERN.exec(pathname);
  return match ? match[1] : null;
}

export function persistentSlotUrl(key: string, origin = window.location.origin): string {
  return `${origin}/minymaton-glasses/k/${key}/`;
}

export async function fetchSlotState(key: string): Promise<StoredAppState | null> {
  const resp = await fetch(`/minymaton-glasses/api/slots/${encodeURIComponent(key)}`, {
    cache: 'no-store',
  });
  if (resp.status === 404) return null;
  if (!resp.ok) {
    throw new Error(`Cannot load persistent glasses session (HTTP ${resp.status})`);
  }
  const body = (await resp.json()) as { state?: Partial<StoredAppState> };
  const s = body.state;
  if (!s || typeof s !== 'object') return null;
  return {
    activeBusId: typeof s.activeBusId === 'string' ? s.activeBusId : 'default',
    customBuses: Array.isArray(s.customBuses) ? s.customBuses : [],
    credentials: s.credentials && typeof s.credentials === 'object' ? s.credentials : {},
    oauthClients: s.oauthClients && typeof s.oauthClients === 'object' ? s.oauthClients : {},
  };
}

export async function createSlotState(state: StoredAppState): Promise<string> {
  const resp = await fetch('/minymaton-glasses/api/slots', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ state }),
  });
  if (!resp.ok) {
    const detail = await resp.text().catch(() => '');
    throw new Error(`Cannot create persistent glasses URL (${resp.status}): ${detail}`);
  }
  const body = (await resp.json()) as { key: string };
  return body.key;
}

export async function updateSlotState(key: string, state: StoredAppState): Promise<void> {
  const resp = await fetch(`/minymaton-glasses/api/slots/${encodeURIComponent(key)}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ state }),
  });
  if (!resp.ok && resp.status !== 404) {
    throw new Error(`Cannot sync persistent glasses session (HTTP ${resp.status})`);
  }
}
