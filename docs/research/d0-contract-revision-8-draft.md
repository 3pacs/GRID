# D0 contract revision 8 (independent reviewer = an independent Claude reviewer session) — APPLIED at signing, 2026-12-08 (history)

> This file is the draft record. Revision 8 is now signed and pinned in the contract itself; the text below describes what the draft did and is kept as history.

Drafted 2026-12-08 by the research owner (Claude), on the operator's "Move signer to Claude". The machine-readable form is
`d0-contract-revision-8-draft.json`. The signed revision 7 body stays pinned and is not edited. This draft is a set of
anchored replacements that apply mechanically to it. Signing and pinning need two things, as for revisions 6 and 7: an
independent reviewer's ACCEPT of this draft, then the operator's separate go.

## Why

Reviews kept stalling. The named reviewer, Codex, only reviewed when a session handed it work. The operator decided that
an independent Claude reviewer session now does what the contract gives the reviewer: source reviews, the §8 duties, G15
qualification and the admission-manifest signature.

## What changes in the contract

- **Header:** the reviewer row names an independent Claude reviewer session; Codex's review record stays as history. The
  signature displays become revision 8; the `{SIGNED_AT}`, `{OPERATOR_GO}` and `{REVIEWED_HEAD}` placeholders are filled
  at signing.
- **§8:** one pointer sentence. The independent reviewer is a fresh-context Claude session that did not author the work it reviews.
- **§9:** G14 and G15 are reviewed, and G15 qualified, by that reviewer.
- **§10.7 (new), draft 2.** It covers:
  - who may review: a fresh-context session that never acted as owner, author, editor or committer of the work, with session ids recorded and the brief naming artifacts, not conclusions;
  - separation of duties;
  - verdicts are kept: a negative verdict is cleared only by a fix at a new head or a written answer to each finding;
  - keys, per the operator's 2026-12-08 choice "Reviewer session signs": a dedicated reviewer key created once by a reviewer session with the operator's one-time approval, and the operator key passphrase-protected or hardware-backed, with each principal adding its own;
  - the known limit: reviewer-key separation is procedural because agents run as the operator's OS user, and the operator's signature is the only cryptographically separate party;
  - what is unchanged.

Draft 1 (`7a2fe02e`) received REQUEST_CHANGES from an independent reviewer on key custody, verdict shopping, authorship checks, the procedural session id and the at-signing list. Draft 2 answers each point.

## What does not change

Sections 1 to 7, byte for byte. Every rule in §8 except the pointer sentence. The frozen admission spec and its pin, the
G15 closure shape (`qualified_by: reviewer`), `VERIFIER_ACCEPTED`, and `allowed_signers`. No outcome has been read, and nothing is
admitted. `tests/test_d0_contract_revision8_draft.py` checks each of these.

## At signing (not in this draft)

The manifest `reviewer` object moves to the new reviewer, gains a `session_id`, and keeps Codex's record under `history`. The key-model documents (`d0_admission.py` docstring, the admission README, the `allowed_signers` comment) are reconciled with rule 4. The draft files and both draft tests become history. The JSON lists every item. The body hash is
re-pinned in `analysis/d0_manifest.py` and in the manifest. The revision 7 test becomes history, and a revision 8 test
checks the signed body.
