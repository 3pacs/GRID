/**
 * Every `colors.<name>` taken from styles/shared.js must exist in every theme.
 *
 * A name that isn't there reads as undefined, so the badge or border it was
 * meant for loses its colour and nothing fails.
 */
import { describe, expect, it } from 'vitest';
import { themes } from '../styles/shared.js';

const SOURCES = import.meta.glob('../**/*.{js,jsx}', { query: '?raw', import: 'default', eager: true });
const SHARED_COLORS = /import\s*\{[^}]*\bcolors\b(?!\s+as\b)[^}]*\}\s*from\s*['"][^'"]*styles\/shared(?:\.js)?['"]/;
const USE = /(?<![\w.$])colors\.(\w+)/g;

const users = Object.entries(SOURCES).filter(([, source]) => SHARED_COLORS.test(source));

/** WCAG contrast of `text` on a badge: its own colour at 0x22 alpha over `base`. */
function badgeContrast(text, base) {
    const rgb = (hex) => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16));
    const luminance = (channels) => {
        const [r, g, b] = channels.map((v) => {
            const c = v / 255;
            return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
        });
        return 0.2126 * r + 0.7152 * g + 0.0722 * b;
    };
    const alpha = 0x22 / 255;
    const [fg, bg] = [rgb(text), rgb(base)];
    const [a, b] = [luminance(fg), luminance(fg.map((v, i) => v * alpha + bg[i] * (1 - alpha)))];
    return (Math.max(a, b) + 0.05) / (Math.min(a, b) + 0.05);
}

describe('shared palette', () => {
    it('has the same names in every theme', () => {
        const names = Object.keys(themes.dark).sort();
        for (const theme of Object.values(themes)) expect(Object.keys(theme).sort()).toEqual(names);
    });

    it('holds every name the app reads from it', () => {
        expect(users.length).toBeGreaterThan(50);
        const missing = users.flatMap(([file, source]) => [...source.matchAll(USE)]
            .map((match) => match[1])
            .filter((name) => !(name in themes.dark))
            .map((name) => `${file}: colors.${name}`));
        expect(missing).toEqual([]);
    });

    it.each(Object.keys(themes))('keeps verdict badges readable in the %s theme', (name) => {
        const theme = themes[name];
        for (const colour of ['green', 'yellow', 'text', 'red']) {
            expect(badgeContrast(theme[colour], theme.bg), colour).toBeGreaterThanOrEqual(4.5);
        }
    });
});
