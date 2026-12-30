import { useState } from 'react';
import { getAdminToken, setAdminToken } from '../services/adminApi';

/** Shown when the admin API asks for a token: saves it in this browser and retries. */
export default function AdminTokenForm({ onSaved }: { onSaved: () => void }) {
  const [value, setValue] = useState(getAdminToken());
  return (
    <form
      className="mt-3 flex items-center gap-2"
      onSubmit={(e) => {
        e.preventDefault();
        setAdminToken(value.trim());
        onSaved();
      }}
    >
      <input
        type="password"
        value={value}
        onChange={(e) => setValue(e.target.value)}
        placeholder="Admin token"
        aria-label="Admin token"
        className="bg-slate-900 border border-slate-700 rounded px-3 py-1.5 text-sm text-slate-200 w-64"
      />
      <button type="submit" className="text-sm px-3 py-1.5 rounded border border-cyan-500/40 text-cyan-300 hover:bg-cyan-500/10">
        Save and retry
      </button>
    </form>
  );
}
