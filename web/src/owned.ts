import { load, loadAll, remove, save } from "./storage";

const PREFIX = "reel.video.";
const KEY = /^#key=([0-9a-f]{32})$/;

/** A video whose key this browser has. */
export type Owned = { id: string; key: string; title: string; addedAt: number };

/** The newest comes first. */
export function listOwned() {
  return loadAll<Owned>(PREFIX).sort((a, b) => b.addedAt - a.addedAt);
}

export function findOwned(id: string) {
  return load<Owned>(PREFIX + id);
}

/** Returns whether the browser can save it. */
export function keepOwned(owned: Owned) {
  return save(PREFIX + owned.id, owned);
}

export function forgetOwned(id: string) {
  remove(PREFIX + id);
}

export function linkTo(id: string) {
  return `${window.location.origin}/f/${id}`;
}

/** What stands after the `#` never reaches a server. */
export function manageLinkTo(id: string, key: string) {
  return `${linkTo(id)}#key=${key}`;
}

/** Takes the key out of the address, so that whoever copies that shares only the link. */
export function takeKeyFromAddress() {
  const { hash, pathname } = window.location;
  if (!hash.startsWith("#key=")) return undefined;
  window.history.replaceState(null, "", pathname);
  // A wrong one, so that the page can say that the link is incomplete.
  return KEY.exec(hash)?.[1] ?? "0".repeat(32);
}
