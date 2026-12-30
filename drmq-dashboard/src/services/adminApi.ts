const TOKEN_KEY = 'drmq_admin_token';

/** The admin API refused the request: the broker needs a token (or this one is wrong). */
export class AdminAuthError extends Error {
  readonly status: number;

  constructor(status: number) {
    super(
      status === 401
        ? 'The broker needs an admin token. Enter the value of its --auth-token below.'
        : 'The broker refused this admin token. Check it matches the broker\'s --auth-token.',
    );
    this.status = status;
    this.name = 'AdminAuthError';
  }
}

export function getAdminToken(): string {
  return (typeof localStorage !== 'undefined' && localStorage.getItem(TOKEN_KEY)) || '';
}

export function setAdminToken(token: string): void {
  if (typeof localStorage === 'undefined') return;
  if (token) localStorage.setItem(TOKEN_KEY, token);
  else localStorage.removeItem(TOKEN_KEY);
}

/** fetch() for the broker's admin API: sends the saved token and turns 401/403 into an AdminAuthError. */
export async function adminFetch(url: string): Promise<Response> {
  const token = getAdminToken();
  const res = await fetch(url, token ? { headers: { Authorization: `Bearer ${token}` } } : undefined);
  if (res.status === 401 || res.status === 403) throw new AdminAuthError(res.status);
  return res;
}
