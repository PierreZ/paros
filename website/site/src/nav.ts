// The sections of the site, in the order of the top bar.
export const NAV = [
  { name: "Learn", path: "paxos/" },
  { name: "Journal playground", path: "playground/flow/" },
  { name: "Cell playground", path: "playground/" },
  { name: "The service", path: "service/" },
  { name: "The code", path: "code/" },
  { name: "The checks", path: "checks/" },
] as const;

export const REPO = "https://github.com/PierreZ/paros";

/** A link inside the site, with the base path in front. */
export function url(path = ""): string {
  const base = import.meta.env.BASE_URL.replace(/\/?$/, "/");
  return base + path.replace(/^\//, "");
}
