# D0 contract revision 8 (independent reviewer = an independent Claude reviewer session): DRAFT, unsigned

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
- **§10.7 (new):** who may review, separation of duties (the owner session never signs as reviewer or holds the reviewer
  key), keys (generated and added only by the operator; G14's two-party rule unchanged), the known limit (independence is
  by context and authorship, not by vendor or model, and the operator's signature remains the human second party), and
  what is unchanged.

## What does not change

Sections 1 to 7, byte for byte. Every rule in §8 except the pointer sentence. The frozen admission spec and its pin, the
G15 closure shape (`qualified_by: reviewer`), `VERIFIER_ACCEPTED`, and `allowed_signers`. No outcome has been read, and nothing is
admitted. `tests/test_d0_contract_revision8_draft.py` checks each of these.

## At signing (not in this draft)

The manifest `reviewer` object moves to the new reviewer, with Codex's record kept under history. The body hash is
re-pinned in `analysis/d0_manifest.py` and in the manifest. The revision 7 test becomes history, and a revision 8 test
checks the signed body.
