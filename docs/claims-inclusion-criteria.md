# Claims Table Inclusion Criteria

This document describes the current rules used by `python fetch.py` to decide whether a transaction is written into the `claims` table in `meteora.db`.

## Scope

- Source wallet: `USER_ACCOUNT` from `config.py`.
- Source transactions: signatures from `getSignaturesForAddress(USER_ACCOUNT)`.
- Relevant program: Meteora DLMM program `LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo`.

## What counts as a claim instruction

A transaction is considered a claim candidate when at least one Meteora instruction resolves to:

- `claim_fee`
- `claim_fee2`
- `claim_reward`
- `claim_reward2`
- any normalized form matching `claim_fee<digits>`
- any normalized form matching `claim_reward<digits>`

Instruction names are resolved from parsed instruction fields first, then by Anchor discriminator decoding from raw instruction data when available.

## Inclusion Decision Flow

For each signature:

1. Load transaction from `transactions_cache`; fetch from RPC if missing.
2. Classify Meteora instructions in the transaction.
3. If `classification["claim"] == 0`:
   - Do not include.
   - Delete any existing rows for that signature from `claims`.
4. If `classification["claim"] > 0`:
   - Try to extract **claim-scoped positive deltas** for `USER_ACCOUNT`.
   - Fallback to full tx positive delta extraction only when:
     - claim-scoped extraction is empty, and
     - `classification["non_claim"] == 0`.
5. If resulting delta map is empty:
   - Do not include.
   - Delete any existing rows for that signature from `claims`.
   - Add signature to `excluded.txt` output set.
6. If resulting delta map is non-empty:
   - Include transaction.
   - Replace rows for that signature in `claims` (idempotent delete+insert).
   - Insert one row per mint with `(signature, timestamp, mint, amount, decimals)`.

## Delta Extraction Rules Used for Inclusion

Primary extraction is claim-scoped:

- Find top-level Meteora instructions that are claim instructions.
- Only read `meta.innerInstructions` groups whose `index` matches those top-level claim instructions.
- From those groups, include only positive incoming transfers to wallet-owned accounts:
  - SPL token `transfer` / `transferChecked`.
  - System `transfer` / `transferWithSeed` lamports to wallet (recorded as wrapped SOL mint `So111...` with 9 decimals).
- Outgoing transfers from the wallet are ignored.

Fallback extraction (non-mixed claim transactions only):

- Uses pre/post token balances (`preTokenBalances` / `postTokenBalances`) for wallet-owned token accounts.
- Adds positive native SOL gain heuristic if applicable.

## Mixed Transactions

Transactions containing both claim and non-claim Meteora instructions are **not automatically excluded**.

- They are counted in metric `mixed_claim_meteora`.
- They are still included in `claims` when claim-scoped deltas are non-empty.
- They are excluded only if no positive deltas are extracted.

## `excluded.txt` Semantics

`excluded.txt` contains Solscan links for signatures that:

- have claim instructions, but
- produced no positive delta for inclusion.

The file is rewritten each run (deduplicated signature list, one link per line).

## Idempotency and Uniqueness

- `claims` primary key: `(signature, mint)`.
- Before inserting, rows for that signature are deleted.
- Re-running `fetch.py` does not duplicate rows for the same signature+mint.
