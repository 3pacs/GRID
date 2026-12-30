// @vitest-environment node
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from 'fs'
import { tmpdir } from 'os'
import { join } from 'path'
import { describe, expect, it } from 'vitest'
import { stampServiceWorker } from '../../sw-version.js'

function build(asset = 'one', worker = "const CACHE_NAME = 'grid-v1';\n") {
    const dir = mkdtempSync(join(tmpdir(), 'sw-'));
    mkdirSync(join(dir, 'assets'));
    writeFileSync(join(dir, 'assets', 'app.js'), asset);
    writeFileSync(join(dir, 'service-worker.js'), worker);
    return dir;
}

describe('stampServiceWorker', () => {
    it('gives the same build the same name, wherever and whenever it is built', () => {
        const [a, b] = [build(), build()];
        const stamp = stampServiceWorker(a);
        expect(stamp).toMatch(/^grid-[0-9a-f]{16}$/);
        expect(stampServiceWorker(b)).toBe(stamp);
        expect(readFileSync(join(a, 'service-worker.js'), 'utf-8')).toBe(`const CACHE_NAME = '${stamp}';\n`);
    });

    it('gives a new name when an asset or the service worker changes', () => {
        const names = [build(), build('two'), build('one', "const CACHE_NAME = 'grid-v1'; // changed\n")].map(stampServiceWorker);
        expect(new Set(names).size).toBe(3);
    });

    it('stops the build when there is no cache name to stamp', () => {
        expect(() => stampServiceWorker(build('one', 'nothing here'))).toThrow(/no grid-v1/);
    });
});
