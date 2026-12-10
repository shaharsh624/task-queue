import { createContext, useContext } from "react";
import { API_ROLES, type ApiRole, type Caller } from "./types";

// Who is signed in (Phase 10). The API enforces every permission; the
// dashboard only uses this to hide controls the key can't use, so a
// viewer isn't offered buttons that would answer 403.
export const CallerContext = createContext<Caller | null>(null);

export function useCaller(): Caller | null {
  return useContext(CallerContext);
}

// can("operator") -> true for operators and admins.
export function useCan(): (need: ApiRole) => boolean {
  const caller = useContext(CallerContext);
  return (need) => caller !== null && API_ROLES.indexOf(caller.role) >= API_ROLES.indexOf(need);
}
