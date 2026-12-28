/** A browser can refuse to save anything, for example in a private window. */
export function save(name: string, value: unknown) {
  try {
    localStorage.setItem(name, JSON.stringify(value));
    return true;
  } catch {
    return false;
  }
}

export function remove(name: string) {
  try {
    localStorage.removeItem(name);
  } catch {
    // Then nothing was saved there either.
  }
}

export function load<T>(name: string) {
  try {
    const text = localStorage.getItem(name);
    return text === null ? undefined : (JSON.parse(text) as T);
  } catch {
    return undefined;
  }
}

/** Each entry has a name of its own, so that two tabs never overwrite each other's. */
export function loadAll<T>(prefix: string) {
  let names: string[] = [];
  try {
    names = Object.keys(localStorage).filter((name) => name.startsWith(prefix));
  } catch {
    // Then there is nothing to load.
  }
  return names.map((name) => load<T>(name)).filter((value) => value !== undefined);
}
