import { OAuthCredentials, resolveUrl } from './buses';

const PENDING_OAUTH_KEY = 'minymaton_glasses_oauth_pending';

export type OAuthMetadata = {
  issuer: string;
  authorizationEndpoint: string;
  tokenEndpoint: string;
  registrationEndpoint: string;
  resource: string;
};

type PendingOAuth = {
  busId: string;
  verifier: string;
  state: string;
  redirectUri: string;
  tokenEndpoint: string;
  clientId: string;
  resource: string;
};

function base64Url(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.length; i += 1) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
}

export function randomTokenUrlSafe(byteLength = 32): string {
  const bytes = new Uint8Array(byteLength);
  crypto.getRandomValues(bytes);
  return base64Url(bytes);
}

export async function pkceS256Challenge(verifier: string): Promise<string> {
  const data = new TextEncoder().encode(verifier);
  const digest = await crypto.subtle.digest('SHA-256', data);
  return base64Url(new Uint8Array(digest));
}

export function currentRedirectUri(): string {
  return window.location.origin + window.location.pathname;
}

export async function discoverOAuth(
  oauthBaseUrl: string,
  defaultResourceUrl: string,
): Promise<OAuthMetadata> {
  const base = resolveUrl(oauthBaseUrl).replace(/\/+$/g, '');
  let resource = defaultResourceUrl;
  let issuer = base;

  const prUrl = `${window.location.origin}/.well-known/oauth-protected-resource/minymaton/mcp`;
  try {
    const prResp = await fetch(prUrl);
    if (prResp.ok) {
      const prJson = (await prResp.json()) as {
        resource?: string;
        authorization_servers?: string[];
      };
      if (prJson.resource) resource = prJson.resource;
      if (Array.isArray(prJson.authorization_servers) && prJson.authorization_servers[0]) {
        issuer = prJson.authorization_servers[0].replace(/\/+$/g, '');
      }
    }
  } catch {
    // Fall back to direct issuer discovery below.
  }

  const asResp = await fetch(`${base}/.well-known/oauth-authorization-server`);
  if (!asResp.ok) {
    throw new Error(`OAuth metadata discovery failed (HTTP ${asResp.status})`);
  }
  const asJson = (await asResp.json()) as {
    issuer?: string;
    authorization_endpoint: string;
    token_endpoint: string;
    registration_endpoint: string;
  };
  return {
    issuer: asJson.issuer || issuer,
    authorizationEndpoint: asJson.authorization_endpoint,
    tokenEndpoint: asJson.token_endpoint,
    registrationEndpoint: asJson.registration_endpoint,
    resource,
  };
}

export async function registerDynamicClient(
  registrationEndpoint: string,
  redirectUri: string,
): Promise<string> {
  const resp = await fetch(registrationEndpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      client_name: 'Minymaton Glasses',
      redirect_uris: [redirectUri],
      grant_types: ['authorization_code', 'refresh_token'],
      response_types: ['code'],
      token_endpoint_auth_method: 'none',
    }),
  });
  if (!resp.ok) {
    const detail = await resp.text();
    throw new Error(`OAuth client registration failed (${resp.status}): ${detail}`);
  }
  const body = (await resp.json()) as { client_id: string };
  if (!body.client_id) {
    throw new Error('OAuth registration response omitted client_id');
  }
  return body.client_id;
}

export async function startOAuthFlow(params: {
  busId: string;
  oauthBaseUrl: string;
  defaultResourceUrl: string;
  cachedClientId?: string;
  onClientRegistered: (cacheKey: string, clientId: string) => void;
}): Promise<void> {
  const redirectUri = currentRedirectUri();
  const meta = await discoverOAuth(params.oauthBaseUrl, params.defaultResourceUrl);
  const cacheKey = `${meta.issuer}::${redirectUri}`;
  let clientId = params.cachedClientId;
  if (!clientId) {
    clientId = await registerDynamicClient(meta.registrationEndpoint, redirectUri);
    params.onClientRegistered(cacheKey, clientId);
  }
  const verifier = randomTokenUrlSafe(32);
  const challenge = await pkceS256Challenge(verifier);
  const state = randomTokenUrlSafe(24);
  const pending: PendingOAuth = {
    busId: params.busId,
    verifier,
    state,
    redirectUri,
    tokenEndpoint: meta.tokenEndpoint,
    clientId,
    resource: meta.resource,
  };
  window.sessionStorage.setItem(PENDING_OAUTH_KEY, JSON.stringify(pending));

  const authUrl = new URL(meta.authorizationEndpoint);
  authUrl.searchParams.set('response_type', 'code');
  authUrl.searchParams.set('client_id', clientId);
  authUrl.searchParams.set('redirect_uri', redirectUri);
  authUrl.searchParams.set('resource', meta.resource);
  authUrl.searchParams.set('code_challenge', challenge);
  authUrl.searchParams.set('code_challenge_method', 'S256');
  authUrl.searchParams.set('state', state);
  window.location.assign(authUrl.toString());
}

export async function completeOAuthCallback(): Promise<{
  busId: string;
  oauth: OAuthCredentials;
} | null> {
  const query = new URLSearchParams(window.location.search);
  const error = query.get('error');
  const code = query.get('code');
  const state = query.get('state');
  if (!error && !code) return null;

  const rawPending = window.sessionStorage.getItem(PENDING_OAUTH_KEY);
  window.sessionStorage.removeItem(PENDING_OAUTH_KEY);
  window.history.replaceState(null, '', window.location.pathname + window.location.hash);

  if (error) {
    const desc = query.get('error_description') || error;
    throw new Error(`OAuth login failed: ${desc}`);
  }
  if (!rawPending) {
    throw new Error('OAuth callback missing pending PKCE session');
  }
  const pending = JSON.parse(rawPending) as PendingOAuth;
  if (!state || state !== pending.state) {
    throw new Error('OAuth state mismatch');
  }
  if (!code) {
    throw new Error('OAuth callback missing authorization code');
  }

  const form = new URLSearchParams({
    grant_type: 'authorization_code',
    code,
    redirect_uri: pending.redirectUri,
    client_id: pending.clientId,
    code_verifier: pending.verifier,
    resource: pending.resource,
  });
  const resp = await fetch(pending.tokenEndpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: form.toString(),
  });
  if (!resp.ok) {
    const text = await resp.text();
    throw new Error(`OAuth token exchange failed (${resp.status}): ${text}`);
  }
  const tokenJson = (await resp.json()) as {
    access_token: string;
    refresh_token?: string;
    expires_in?: number;
  };
  return {
    busId: pending.busId,
    oauth: {
      clientId: pending.clientId,
      tokenEndpoint: pending.tokenEndpoint,
      resource: pending.resource,
      accessToken: tokenJson.access_token,
      refreshToken: tokenJson.refresh_token,
      expiresAtMs: tokenJson.expires_in ? Date.now() + tokenJson.expires_in * 1000 : undefined,
    },
  };
}

export class OAuthRefreshError extends Error {
  constructor(
    message: string,
    readonly httpStatus?: number,
    readonly permanent = false,
  ) {
    super(message);
  }
}

export async function refreshOAuthCredentials(
  oauth: OAuthCredentials,
): Promise<OAuthCredentials> {
  if (!oauth.refreshToken) {
    throw new OAuthRefreshError('OAuth session expired and has no refresh token', 401, true);
  }
  const form = new URLSearchParams({
    grant_type: 'refresh_token',
    refresh_token: oauth.refreshToken,
    client_id: oauth.clientId,
    resource: oauth.resource,
  });
  const resp = await fetch(oauth.tokenEndpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: form.toString(),
  });
  if (!resp.ok) {
    const text = await resp.text();
    const permanent = resp.status === 400 || resp.status === 401;
    throw new OAuthRefreshError(`OAuth refresh failed (${resp.status}): ${text}`, resp.status, permanent);
  }
  const tokenJson = (await resp.json()) as {
    access_token: string;
    refresh_token?: string;
    expires_in?: number;
  };
  return {
    ...oauth,
    accessToken: tokenJson.access_token,
    refreshToken: tokenJson.refresh_token ?? oauth.refreshToken,
    expiresAtMs: tokenJson.expires_in ? Date.now() + tokenJson.expires_in * 1000 : oauth.expiresAtMs,
  };
}
