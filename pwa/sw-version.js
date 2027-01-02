import { createHash } from 'crypto'
import { readFileSync, readdirSync, writeFileSync } from 'fs'
import { join, relative, sep } from 'path'

const CACHE_PLACEHOLDER = /grid-v1/g;

function filesUnder(dir) {
    return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
        const path = join(dir, entry.name);
        return entry.isDirectory() ? filesUnder(path) : [path];
    });
}

/**
 * Name the service worker's cache after what was built, and return that name.
 *
 * The name covers every built file, the unstamped service worker included. The
 * same source therefore gives the same bytes on every build, which is what lets
 * scripts/release_record.py compare two builds, while any changed file still
 * gives browsers a new version. A clock value here made every build differ.
 */
export function stampServiceWorker(outDir) {
    const swPath = join(outDir, 'service-worker.js');
    const source = readFileSync(swPath, 'utf-8');
    if (!source.match(CACHE_PLACEHOLDER)) throw new Error(`${swPath} has no grid-v1 cache name to stamp`);
    const digest = createHash('sha256');
    const files = filesUnder(outDir).map((path) => [relative(outDir, path).split(sep).join('/'), path]);
    for (const [name, path] of files.sort(([a], [b]) => (a < b ? -1 : 1))) {
        digest.update(`${name}\0${createHash('sha256').update(readFileSync(path)).digest('hex')}\n`);
    }
    const stamp = `grid-${digest.digest('hex').slice(0, 16)}`;
    writeFileSync(swPath, source.replace(CACHE_PLACEHOLDER, stamp), 'utf-8');
    return stamp;
}
