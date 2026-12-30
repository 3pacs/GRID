# D0 admission signatures

**Is an idea ready to sign? Run `python -m analysis.d0_readiness`.** It prints `READY TO SIGN: none` or the ids, then each idea's count against its floor. Only that answers the question. The two registered keys don't, and neither does `python -m analysis.d0_manifest` printing OK: with nothing labelled `ADMITTED` it has nothing to refuse. Signing comes after an idea has collected its full count, never before.

These files feed the D0 admission verifier, `analysis/d0_admission.py` (contract §8, §9 G14).

- `allowed_signers`: the public keys trusted to admit a hypothesis. It lists the `reviewer` key (added 2026-12-21) and the `operator` key (added 2026-12-22). Both principals' signatures are still required for each hypothesis, with every check below. The reviewer and the operator each add their own key, under the principal `reviewer` or `operator`, in a reviewed commit. A key is never added on someone else's behalf. Under contract revision 8 (section 10.7), the reviewer is an independent Claude reviewer session: the `reviewer` key is created once by a reviewer session on the operator's one-time approval and is used only for reviewer statements, and the `operator` key is passphrase-protected or hardware-backed so that no agent can use it. Before the operator signs an admission, the operator confirms that `reviewer.session_id` names a session whose ACCEPT is posted at that exact head and manifest digest and that is not among the authors. Removing a key from this file makes every signature it made fail verification; the affected hypotheses are refused until re-checked and re-signed.
- `<hypothesis>.<principal>.sig`: one SSH signature per hypothesis and principal.

A hypothesis is admitted only when all of these hold:
1. `VERIFIER_ACCEPTED` is `True` in `analysis/d0_admission.py`. It is flipped only after the reviewer accepts the verifier, in its own commit.
2. The hypothesis is one of the supported ones in `FROZEN_SPEC` (`analysis/d0_admission.py`, pinned in `FROZEN_SPEC_SHA256`). Its required inputs, floors, level, window, coverage scope and blocking gaps come from that frozen spec, never from the manifest, and the manifest's copies must agree with it.
3. The manifest carries everything the verifier lists for that hypothesis:
   - `required_inputs`: exactly the frozen ids, each one admitted;
   - `coverage.measured_n` and a typed coverage receipt (`d0-coverage-receipt/1`: hypothesis, frozen scope, unit, inputs, the same count; D1 adds per-horizon cells and the G15 closure hash);
   - `blocking_gaps`, including every frozen gap, each with a typed `closure` (`state: "CLOSED"`, `closed_at`, an `evidence` receipt of a `d0-gap-closure/1` file). A `status` string never closes a gap. G15's evidence also carries the typed price-only exception;
   - `admission.signed_at`;
   - `reviewer.signed` exactly `true`, with `signed_at` and `manifest_sha256`.
4. The dates are real `YYYY-MM-DD`, none in the future, and in this order: owner `signed_at` ≤ `reviewer.signed_at` ≤ `admission.signed_at`; every blocking-gap `closed_at` ≤ `admission.signed_at`; the coverage receipt's `measured_at` ≤ `reviewer.signed_at` (the reviewer re-runs the count before signing, contract §8); for a judged historical D1, G15 `closed_at` ≤ `measured_at`.
5. Both principals have signed the hypothesis's statement. The statement names the owner's, the reviewer's and the admission dates, so relabelling any of them after signing is refused.

## Signing one hypothesis

Only for an idea that `python -m analysis.d0_readiness` lists as ready to sign.

Signing comes last: set every manifest field first, including `reviewer.signed_at`, because any later manifest edit invalidates the signatures. Only the reviewer fields `signed` and `manifest_sha256` are excluded from the digest, so only they can be recorded afterwards.

```bash
python -m analysis.d0_admission statement D2-H2 > /tmp/D2-H2.statement
ssh-keygen -Y sign -f ~/.ssh/<your-key> -n grid-d0-admission /tmp/D2-H2.statement
cp /tmp/D2-H2.statement.sig docs/research/d0-admission/D2-H2.<reviewer|operator>.sig
python -m analysis.d0_manifest   # must print OK
```

`python -m analysis.d0_admission digest` prints the manifest digest that the statement binds.

## The look ledger

`look-ledger.jsonl` (created by the first registration; `analysis/d1_look_gate.py`) records the one look each hypothesis and cell gets. Operating rule:

0. On the one host that will open the look, as the user that runs it, create its place once (`python -m analysis.d1_look_gate place init`) and read its digest (`place show`). The token stays in that user's `~/.config/grid/d1-look-place`, outside every checkout, and is never committed or replaced; the ledger holds only its sha256. The door accepts only one private regular file (mode 0600 or 0400, no hard link) in a directory no one else can write, as `place init` creates it. `place init` checks that directory before it writes anything: if `~/.config/grid` already exists group- or world-writable (a umask of 002 makes it so), it refuses and says to run `chmod 700` on it, then run `place init` again. It creates the token through the directory it checked, sets the token's mode to 0600 whatever the umask, and makes `~/.config` private when it has to create it. Register with the digest, never the raw token: `register` refuses this host's raw token.
1. Register the look (`python -m analysis.d1_look_gate register <hypothesis> --cell <cell> --look-date <date> --place <digest>`) and commit the `REGISTERED` line through review before its date. The reviewer checks that the digest is the reading host's `place show`.
2. Run the look on that date, on that host, in the checkout that holds the committed registration.
3. Commit the `OPENED` and `CLOSED` lines straight after the look, with the result. Do not replace or reset the checkout in between: lines that were never committed exist only on that disk.

In a git checkout the ledger committed at `HEAD` must be a byte prefix of the ledger on disk. A ledger that was truncated, deleted or rewritten after it was committed is refused by `python -m analysis.d1_look_gate check` and denies every registration and every look. The anchor does not cover a line that was never committed or a rewound `.git`. A tree with no `.git` at all is refused by both doors.

A registration also pins two things the door checks on the look date (operator choices of 2026-12-10):

- **Place** (`place_sha256`): the door opens only where the local place token hashes to the registered digest, so a second checkout or host holding the same committed registration cannot read it. Copying the token on purpose is outside this.
- **Basis** (`basis_sha256`): the sha256 of the hypothesis's manifest row (without its admission signing date) and the manifest entries of its required inputs and blocking gaps. A changed basis does not open; an unrelated manifest edit, re-signed, does not touch it, and neither does reordering `required_inputs` or `blocking_gaps`. Signatures are re-verified at the look either way. The basis is the evidence, not the rules: a reviewed contract revision that changes the frozen spec without moving the window forces a re-sign, and a registered look on unchanged evidence then opens under the revised rules.

A refusal writes nothing. A look not opened on its date is spent as abandoned. A frozen-window change is a new contract revision and makes the existing ledger unreadable until a reviewed ledger step exists.

