// Names, pictures, and descriptions, straight from Bluesky's public API to this browser.
//
// The website never sees or stores them. A page works without them, and then shows only what the
// ledger has.

const API = "https://public.api.bsky.app/xrpc/app.bsky.actor.getProfiles";
// The most that the API takes.
const MAXIMUM_COUNT = 25;
const PICTURE_ORIGIN = "https://cdn.bsky.app/";

/** Read the profiles of accounts, and call `onProfiles` with a map from DID after each part. */
export async function readProfiles(dids, onProfiles) {
  const parts = [];
  for (let start = 0; start < dids.length; start += MAXIMUM_COUNT) {
    parts.push(dids.slice(start, start + MAXIMUM_COUNT));
  }
  await Promise.all(parts.map(async (part) => onProfiles(part, await readPart(part))));
}

/** Return the profiles of one part. After a failure, the map is null. */
async function readPart(dids) {
  const query = new URLSearchParams(dids.map((did) => ["actors", did]));
  try {
    const response = await fetch(`${API}?${query}`, { credentials: "omit" });
    if (!response.ok) return null;
    const { profiles } = await response.json();
    return new Map(profiles.map((profile) => [profile.did, profile]));
  } catch {
    return null;
  }
}

/** Return the address of a small picture, or null if there is none that a page may show. */
export function findPicture(profile) {
  const url = profile.avatar;
  if (typeof url !== "string" || !url.startsWith(PICTURE_ORIGIN)) return null;
  return url.replace("/img/avatar/plain/", "/img/avatar_thumbnail/plain/");
}
