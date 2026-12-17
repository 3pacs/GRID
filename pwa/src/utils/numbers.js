// Strict number reading for values that come from an API (#959).
//
// `Number()` coerces blank strings, false, [] and [0] to 0, so it must never be applied to an
// unchecked shape. Only a finite JSON number, or a string that is a plain decimal after trimming
// (the API may send numeric strings), is a value; null, undefined, booleans, arrays, objects,
// BigInt, NaN, +/-Infinity and strings such as "0x10", "1,5" or "NaN" are not.
// A string whose digits are not all zero but which reads as 0 (an underflow such as "1e-999") is
// not a value either: it would otherwise show as a stated zero (#1583).
const PLAIN_DECIMAL = /^[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?$/;

export function finiteNumberOrNull(value) {
    if (typeof value === 'number') return Number.isFinite(value) ? value : null;
    if (typeof value === 'string') {
        const t = value.trim();
        if (!PLAIN_DECIMAL.test(t)) return null;
        const n = Number(t);
        if (!Number.isFinite(n)) return null;
        if (n === 0 && /[1-9]/.test(t.split(/[eE]/)[0])) return null;
        return n;
    }
    return null;
}

// A fraction such as a confidence or a kelly size: a value in [0, 1], else null. Out of range is not
// clamped into range; 1e308 would otherwise render as "Infinity%" once scaled to a percent (#1583).
export function fractionOrNull(value) {
    const n = finiteNumberOrNull(value);
    return n !== null && n >= 0 && n <= 1 ? n : null;
}

// A price: a value in (0, 1e9], else null. 0 is not a price, and a huge value renders as exponent
// text ("$1e+308"). The API applies the same bound (api/routers/trade_tickets.py MAX_TICKET_PRICE).
export const MAX_DISPLAY_PRICE = 1e9;
export function priceOrNull(value) {
    const n = finiteNumberOrNull(value);
    return n !== null && n > 0 && n <= MAX_DISPLAY_PRICE ? n : null;
}

// A price below one cent: only bad data produces one (#1583). It is shown as "<$0.01" and flagged as a
// data issue, never as exponent text ("$1e-7") or "$0.00". The API flags the same threshold
// (api/routers/trade_tickets.py SUB_CENT_PRICE, data_issues).
export const SUB_CENT_PRICE = 0.01;
export function isSubCentPrice(value) {
    const n = priceOrNull(value);
    return n !== null && n < SUB_CENT_PRICE;
}

// A ticket's strike as written on its card: "$180", "$182.5", "<$0.01" or "strike n/a".
export function strikeText(value) {
    const n = priceOrNull(value);
    if (n === null) return 'strike n/a';
    if (n < SUB_CENT_PRICE) return '<$0.01';
    return '$' + Number(n.toFixed(2));
}

// The labels of a ticket's price fields that hold a sub-cent price (empty when none).
const TICKET_PRICE_LABELS = [
    ['strike', 'strike'], ['entry_premium', 'entry'], ['target_premium', 'target'],
    ['stop_premium', 'stop'], ['invalidation_price', 'invalidation'],
];
export function subCentTicketFields(ticket) {
    if (!ticket || typeof ticket !== 'object') return [];
    return TICKET_PRICE_LABELS.filter(([key]) => isSubCentPrice(ticket[key])).map(([, label]) => label);
}
export function subCentNote(fields) {
    return fields.length ? 'Sub-cent price (data issue): ' + fields.join(', ') : null;
}

// Where a ticket's premiums got their implied vol (#1583): a measured IV, or the 0.30 default when
// the latest options row had none. A basis the API did not state is unknown, never "measured".
export const IV_BASIS_MEASURED = 'measured';
export const IV_BASIS_DEFAULT = 'default_0.30';
export function ivBasisText(basis) {
    if (basis === IV_BASIS_MEASURED) return 'IV measured';
    if (basis === IV_BASIS_DEFAULT) return 'IV default 0.30 (no measured IV)';
    return 'IV basis unknown';
}
