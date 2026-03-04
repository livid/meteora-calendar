import argparse
import hashlib
import json
import re
import sqlite3
import time
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

import crayons
import requests

from config import RPC_URL, USER_ACCOUNT

DB_PATH = "meteora.db"
EXCLUDED_TX_OUTPUT_PATH = "excluded.txt"
METEORA_DLMM_PROGRAM_ID = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"
NATIVE_SOL_MINT = "So11111111111111111111111111111111111111112"
TARGET_INSTRUCTIONS = {"claim_fee", "claim_fee2", "claim_reward", "claim_reward2"}
EXCLUDED_MIXED_ACTION_INSTRUCTIONS = {"remove_liquidity_by_range2"}
BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
BASE58_INDEX = {char: idx for idx, char in enumerate(BASE58_ALPHABET)}
ANCHOR_DISCRIMINATORS = {
    instruction: hashlib.sha256(f"global:{instruction}".encode("utf-8")).digest()[:8]
    for instruction in (TARGET_INSTRUCTIONS | EXCLUDED_MIXED_ACTION_INSTRUCTIONS)
}
ANCHOR_DISCRIMINATOR_LOOKUP = {value: key for key, value in ANCHOR_DISCRIMINATORS.items()}


def rpc_call(session: requests.Session, method: str, params: List[object]) -> object:
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    response = session.post(RPC_URL, json=payload, timeout=45)
    response.raise_for_status()
    body = response.json()
    if body.get("error"):
        raise RuntimeError(f"RPC {method} failed: {body['error']}")
    return body.get("result")


def iter_signatures_for_address(
    session: requests.Session,
    wallet_address: str,
    limit: int = 1000,
    max_pages: Optional[int] = None,
) -> Iterator[Dict[str, object]]:
    before: Optional[str] = None
    page = 0
    total = 0
    while True:
        options: Dict[str, object] = {"limit": limit}
        if before:
            options["before"] = before

        result = rpc_call(session, "getSignaturesForAddress", [wallet_address, options]) or []
        if not isinstance(result, list) or not result:
            break

        page += 1
        total += len(result)
        newest = result[0].get("blockTime") if isinstance(result[0], dict) else None
        oldest = result[-1].get("blockTime") if isinstance(result[-1], dict) else None
        print(
            f"[signatures] page={page} fetched={len(result)} total={total} "
            f"newest_block_time={newest} oldest_block_time={oldest}"
        )

        for signature_info in result:
            if isinstance(signature_info, dict):
                yield signature_info

        if max_pages is not None and page >= max_pages:
            break

        last_entry = result[-1]
        before = last_entry.get("signature") if isinstance(last_entry, dict) else None
        if not isinstance(before, str) or not before:
            break


def fetch_transaction(session: requests.Session, signature: str) -> Optional[Dict[str, object]]:
    params: List[object] = [
        signature,
        {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
    ]
    result = rpc_call(session, "getTransaction", params)
    if isinstance(result, dict):
        return result
    return None


def iter_all_instructions(transaction: Dict[str, object]) -> Iterable[Dict[str, object]]:
    tx_obj = transaction.get("transaction", {})
    message = tx_obj.get("message", {}) if isinstance(tx_obj, dict) else {}

    for instruction in message.get("instructions", []) or []:
        if isinstance(instruction, dict):
            yield instruction

    meta = transaction.get("meta", {})
    inner_groups = meta.get("innerInstructions", []) if isinstance(meta, dict) else []
    for group in inner_groups or []:
        for instruction in group.get("instructions", []) or []:
            if isinstance(instruction, dict):
                yield instruction


def build_account_key_lookup(transaction: Dict[str, object]) -> List[str]:
    account_keys: List[str] = []

    tx_obj = transaction.get("transaction", {})
    message = tx_obj.get("message", {}) if isinstance(tx_obj, dict) else {}
    raw_account_keys = message.get("accountKeys", []) or []
    for key in raw_account_keys:
        if isinstance(key, str):
            account_keys.append(key)
            continue

        if isinstance(key, dict):
            pubkey = key.get("pubkey")
            if isinstance(pubkey, str):
                account_keys.append(pubkey)
                continue

            to_string = key.get("toString")
            if isinstance(to_string, str):
                account_keys.append(to_string)

    meta = transaction.get("meta", {})
    loaded = meta.get("loadedAddresses", {}) if isinstance(meta, dict) else {}
    if isinstance(loaded, dict):
        for bucket in ("writable", "readonly"):
            for key in loaded.get(bucket, []) or []:
                if isinstance(key, str):
                    account_keys.append(key)

    return account_keys


def normalize_instruction_name(name: str) -> str:
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    normalized = re.sub(r"[^A-Za-z0-9]+", "_", normalized)
    return normalized.strip("_").lower()


def is_target_instruction_name(name: Optional[str]) -> bool:
    if not name:
        return False

    normalized = normalize_instruction_name(name)
    if normalized in TARGET_INSTRUCTIONS:
        return True
    if re.fullmatch(r"claim_fee\d+", normalized):
        return True
    if re.fullmatch(r"claim_reward\d+", normalized):
        return True
    return False


def extract_instruction_name(instruction: Dict[str, object]) -> Optional[str]:
    parsed = instruction.get("parsed")
    candidates: List[str] = []

    for key in ("type", "instructionType", "instruction", "name"):
        value = instruction.get(key)
        if isinstance(value, str):
            candidates.append(value)

    if isinstance(parsed, str):
        candidates.append(parsed)
    elif isinstance(parsed, dict):
        for key in ("type", "instructionType", "name"):
            value = parsed.get(key)
            if isinstance(value, str):
                candidates.append(value)

        info = parsed.get("info")
        if isinstance(info, dict):
            for key in ("instruction", "instructionType", "type", "name"):
                value = info.get(key)
                if isinstance(value, str):
                    candidates.append(value)

    for candidate in candidates:
        normalized = normalize_instruction_name(candidate)
        if normalized:
            return normalized
    return None


def extract_instruction_data(instruction: Dict[str, object]) -> Optional[str]:
    candidates: List[str] = []

    for key in ("data", "instructionData"):
        value = instruction.get(key)
        if isinstance(value, str):
            candidates.append(value)

    parsed = instruction.get("parsed")
    if isinstance(parsed, dict):
        for key in ("data", "instructionData"):
            value = parsed.get(key)
            if isinstance(value, str):
                candidates.append(value)

        info = parsed.get("info")
        if isinstance(info, dict):
            for key in ("data", "instructionData"):
                value = info.get(key)
                if isinstance(value, str):
                    candidates.append(value)

    for candidate in candidates:
        candidate = candidate.strip()
        if candidate:
            return candidate
    return None


def base58_decode(data: str) -> Optional[bytes]:
    if not data:
        return b""

    number = 0
    for char in data:
        value = BASE58_INDEX.get(char)
        if value is None:
            return None
        number = number * 58 + value

    decoded = b""
    if number > 0:
        decoded = number.to_bytes((number.bit_length() + 7) // 8, byteorder="big")

    leading_zeros = len(data) - len(data.lstrip("1"))
    return (b"\x00" * leading_zeros) + decoded


def decode_anchor_instruction_name(data_b58: str) -> Optional[str]:
    decoded = base58_decode(data_b58)
    if not decoded or len(decoded) < 8:
        return None
    return ANCHOR_DISCRIMINATOR_LOOKUP.get(decoded[:8])


def extract_program_id(instruction: Dict[str, object], account_keys: List[str]) -> Optional[str]:
    program_id = instruction.get("programId")
    if isinstance(program_id, str):
        return program_id
    if isinstance(program_id, dict):
        for key in ("toString", "pubkey"):
            value = program_id.get(key)
            if isinstance(value, str):
                return value

    program_id_index = instruction.get("programIdIndex")
    if isinstance(program_id_index, int) and 0 <= program_id_index < len(account_keys):
        return account_keys[program_id_index]

    return None


def get_meteora_instruction_name(instruction: Dict[str, object]) -> Optional[str]:
    instruction_name = extract_instruction_name(instruction)
    if instruction_name:
        return normalize_instruction_name(instruction_name)

    instruction_data = extract_instruction_data(instruction)
    if instruction_data:
        anchor_name = decode_anchor_instruction_name(instruction_data)
        if anchor_name:
            return normalize_instruction_name(anchor_name)
    return None


def get_meteora_instruction_classification(transaction: Dict[str, object]) -> Dict[str, int]:
    account_keys = build_account_key_lookup(transaction)
    claim_instruction_count = 0
    non_claim_instruction_count = 0
    unknown_instruction_count = 0
    total_meteora_instruction_count = 0

    for instruction in iter_all_instructions(transaction):
        if extract_program_id(instruction, account_keys) != METEORA_DLMM_PROGRAM_ID:
            continue

        total_meteora_instruction_count += 1
        instruction_name = get_meteora_instruction_name(instruction)
        if not instruction_name:
            unknown_instruction_count += 1
            continue

        if is_target_instruction_name(instruction_name):
            claim_instruction_count += 1
        else:
            non_claim_instruction_count += 1

    return {
        "claim": claim_instruction_count,
        "non_claim": non_claim_instruction_count,
        "unknown": unknown_instruction_count,
        "total": total_meteora_instruction_count,
    }


def should_count_as_claim_transaction(transaction: Dict[str, object]) -> bool:
    stats = get_meteora_instruction_classification(transaction)
    return stats["claim"] > 0


def build_token_balance_map(token_balances: List[Dict[str, object]]) -> Dict[int, Dict[str, object]]:
    by_account_index: Dict[int, Dict[str, object]] = {}
    for balance in token_balances:
        account_index = balance.get("accountIndex")
        mint = balance.get("mint")
        owner = balance.get("owner")
        ui_amount = balance.get("uiTokenAmount", {})

        if not isinstance(account_index, int) or not isinstance(mint, str) or not isinstance(ui_amount, dict):
            continue

        raw_amount = ui_amount.get("amount")
        decimals = ui_amount.get("decimals", 0)
        if raw_amount is None:
            continue

        try:
            amount_int = int(str(raw_amount))
            decimals_int = int(decimals)
        except (TypeError, ValueError):
            continue

        by_account_index[account_index] = {
            "mint": mint,
            "owner": owner if isinstance(owner, str) else None,
            "amount": amount_int,
            "decimals": decimals_int,
        }
    return by_account_index


def extract_positive_token_deltas(
    transaction: Dict[str, object], owner_filter: Optional[str] = None
) -> Dict[str, Dict[str, int]]:
    meta = transaction.get("meta", {})
    if not isinstance(meta, dict):
        return {}

    pre_balances = meta.get("preTokenBalances", []) or []
    post_balances = meta.get("postTokenBalances", []) or []
    if not isinstance(pre_balances, list) or not isinstance(post_balances, list):
        return {}

    pre_by_index = build_token_balance_map(pre_balances)
    post_by_index = build_token_balance_map(post_balances)

    deltas_by_mint: Dict[str, Dict[str, int]] = {}
    account_indexes = set(pre_by_index) | set(post_by_index)
    for account_index in account_indexes:
        pre = pre_by_index.get(account_index)
        post = post_by_index.get(account_index)
        if not pre and not post:
            continue

        source = post or pre
        if not source:
            continue

        mint = source["mint"]
        owner = source.get("owner")
        if owner_filter and owner != owner_filter:
            continue

        decimals = int(source["decimals"])
        pre_amount = int(pre["amount"]) if pre else 0
        post_amount = int(post["amount"]) if post else 0
        delta = post_amount - pre_amount
        if delta <= 0:
            continue

        mint_entry = deltas_by_mint.setdefault(mint, {"amount": 0, "decimals": decimals})
        mint_entry["amount"] += delta
        mint_entry["decimals"] = decimals

    if owner_filter and NATIVE_SOL_MINT not in deltas_by_mint:
        native_lamports = extract_positive_native_sol_lamports(transaction, owner_filter)
        if native_lamports > 0:
            deltas_by_mint[NATIVE_SOL_MINT] = {"amount": native_lamports, "decimals": 9}

    return deltas_by_mint


def extract_system_transfer_lamports_to_wallet(
    transaction: Dict[str, object], wallet_address: str
) -> int:
    total_lamports = 0
    for instruction in iter_all_instructions(transaction):
        program = instruction.get("program")
        program_id = instruction.get("programId")
        if program != "system" and program_id != "11111111111111111111111111111111":
            continue

        parsed = instruction.get("parsed")
        if not isinstance(parsed, dict):
            continue

        instruction_type = parsed.get("type")
        if instruction_type not in {"transfer", "transferWithSeed"}:
            continue

        info = parsed.get("info")
        if not isinstance(info, dict):
            continue

        destination = info.get("destination") or info.get("to")
        source = info.get("source") or info.get("from")
        if destination != wallet_address or source == wallet_address:
            continue

        lamports_raw = info.get("lamports")
        try:
            lamports = int(str(lamports_raw))
        except (TypeError, ValueError):
            continue

        if lamports > 0:
            total_lamports += lamports

    return total_lamports


def extract_positive_system_transfer_lamports_from_instruction(
    instruction: Dict[str, object], wallet_address: str
) -> int:
    program = instruction.get("program")
    program_id = instruction.get("programId")
    if program != "system" and program_id != "11111111111111111111111111111111":
        return 0

    parsed = instruction.get("parsed")
    if not isinstance(parsed, dict):
        return 0

    instruction_type = normalize_instruction_name(str(parsed.get("type") or ""))
    if instruction_type not in {"transfer", "transfer_with_seed"}:
        return 0

    info = parsed.get("info")
    if not isinstance(info, dict):
        return 0

    destination = info.get("destination") or info.get("to")
    source = info.get("source") or info.get("from")
    if destination != wallet_address or source == wallet_address:
        return 0

    lamports_raw = info.get("lamports")
    try:
        lamports = int(str(lamports_raw))
    except (TypeError, ValueError):
        return 0

    return lamports if lamports > 0 else 0


def extract_positive_native_sol_lamports(transaction: Dict[str, object], wallet_address: str) -> int:
    system_transfer_lamports = extract_system_transfer_lamports_to_wallet(transaction, wallet_address)
    if system_transfer_lamports > 0:
        return system_transfer_lamports

    account_keys = build_account_key_lookup(transaction)
    wallet_indexes = [index for index, key in enumerate(account_keys) if key == wallet_address]
    if not wallet_indexes:
        return 0

    meta = transaction.get("meta", {})
    if not isinstance(meta, dict):
        return 0

    pre_balances = meta.get("preBalances", []) or []
    post_balances = meta.get("postBalances", []) or []
    if not isinstance(pre_balances, list) or not isinstance(post_balances, list):
        return 0

    net_gain = 0
    for index in wallet_indexes:
        if index >= len(pre_balances) or index >= len(post_balances):
            continue
        try:
            pre_amount = int(pre_balances[index])
            post_amount = int(post_balances[index])
        except (TypeError, ValueError):
            continue
        net_gain += post_amount - pre_amount

    if net_gain <= 0:
        return 0

    fee_payer_is_wallet = bool(account_keys) and account_keys[0] == wallet_address
    fee_lamports = 0
    if fee_payer_is_wallet:
        try:
            fee_lamports = int(meta.get("fee") or 0)
        except (TypeError, ValueError):
            fee_lamports = 0

    adjusted_gain = net_gain + fee_lamports
    return adjusted_gain if adjusted_gain > 0 else 0


def build_token_account_metadata(transaction: Dict[str, object]) -> Dict[str, Dict[str, object]]:
    account_keys = build_account_key_lookup(transaction)
    metadata: Dict[str, Dict[str, object]] = {}

    meta = transaction.get("meta", {})
    if isinstance(meta, dict):
        for bucket in ("preTokenBalances", "postTokenBalances"):
            balances = meta.get(bucket, []) or []
            if not isinstance(balances, list):
                continue

            for balance in balances:
                if not isinstance(balance, dict):
                    continue

                account_index = balance.get("accountIndex")
                if not isinstance(account_index, int) or not (0 <= account_index < len(account_keys)):
                    continue

                account = account_keys[account_index]
                entry = metadata.setdefault(account, {})

                owner = balance.get("owner")
                mint = balance.get("mint")
                if isinstance(owner, str) and owner:
                    entry["owner"] = owner
                if isinstance(mint, str) and mint:
                    entry["mint"] = mint

                ui_amount = balance.get("uiTokenAmount")
                if isinstance(ui_amount, dict):
                    decimals_raw = ui_amount.get("decimals")
                    try:
                        decimals_int = int(decimals_raw)
                    except (TypeError, ValueError):
                        decimals_int = None
                    if decimals_int is not None:
                        entry["decimals"] = decimals_int

    for instruction in iter_all_instructions(transaction):
        parsed = instruction.get("parsed")
        if not isinstance(parsed, dict):
            continue

        info = parsed.get("info")
        if not isinstance(info, dict):
            continue

        instruction_type = normalize_instruction_name(str(parsed.get("type") or ""))
        if instruction_type in {"initialize_account", "initialize_account2", "initialize_account3"}:
            account = info.get("account")
            if not isinstance(account, str) or not account:
                continue
            entry = metadata.setdefault(account, {})
            owner = info.get("owner")
            mint = info.get("mint")
            if isinstance(owner, str) and owner:
                entry["owner"] = owner
            if isinstance(mint, str) and mint:
                entry["mint"] = mint
        elif instruction_type in {"create", "create_idempotent"}:
            account = info.get("account")
            if not isinstance(account, str) or not account:
                continue
            entry = metadata.setdefault(account, {})
            owner = info.get("owner") or info.get("wallet")
            mint = info.get("mint")
            if isinstance(owner, str) and owner:
                entry["owner"] = owner
            if isinstance(mint, str) and mint:
                entry["mint"] = mint

    return metadata


def add_positive_token_delta_from_instruction(
    instruction: Dict[str, object],
    deltas_by_mint: Dict[str, Dict[str, int]],
    token_account_metadata: Dict[str, Dict[str, object]],
    owner_filter: Optional[str],
) -> None:
    parsed = instruction.get("parsed")
    if not isinstance(parsed, dict):
        return

    info = parsed.get("info")
    if not isinstance(info, dict):
        return

    instruction_type = normalize_instruction_name(str(parsed.get("type") or ""))
    if instruction_type not in {"transfer", "transfer_checked"}:
        return

    destination = info.get("destination") or info.get("to")
    source = info.get("source") or info.get("from")
    if not isinstance(destination, str) or not destination:
        return

    destination_metadata = token_account_metadata.get(destination, {})
    destination_owner = info.get("destinationOwner")
    if not isinstance(destination_owner, str) or not destination_owner:
        destination_owner = (
            destination_metadata.get("owner")
            if isinstance(destination_metadata.get("owner"), str)
            else None
        )

    if owner_filter:
        if destination != owner_filter and destination_owner != owner_filter:
            return
        if source == owner_filter:
            return

    token_amount = info.get("tokenAmount")
    raw_amount = token_amount.get("amount") if isinstance(token_amount, dict) else None
    if raw_amount is None:
        raw_amount = info.get("amount")

    try:
        amount_int = int(str(raw_amount))
    except (TypeError, ValueError):
        return

    if amount_int <= 0:
        return

    mint = info.get("mint")
    if not isinstance(mint, str) or not mint:
        mint = destination_metadata.get("mint") if isinstance(destination_metadata.get("mint"), str) else None
    if not isinstance(mint, str) or not mint:
        return

    decimals_raw = token_amount.get("decimals") if isinstance(token_amount, dict) else None
    if decimals_raw is None:
        decimals_raw = destination_metadata.get("decimals")
    try:
        decimals_int = int(decimals_raw)
    except (TypeError, ValueError):
        decimals_int = 0

    mint_entry = deltas_by_mint.setdefault(mint, {"amount": 0, "decimals": decimals_int})
    mint_entry["amount"] += amount_int
    mint_entry["decimals"] = decimals_int


def extract_claim_scoped_positive_token_deltas(
    transaction: Dict[str, object], owner_filter: Optional[str] = None
) -> Dict[str, Dict[str, int]]:
    tx_obj = transaction.get("transaction", {})
    message = tx_obj.get("message", {}) if isinstance(tx_obj, dict) else {}
    top_level_instructions = message.get("instructions", []) or []
    if not isinstance(top_level_instructions, list):
        return {}

    account_keys = build_account_key_lookup(transaction)
    claim_instruction_indexes = set()
    for index, instruction in enumerate(top_level_instructions):
        if not isinstance(instruction, dict):
            continue
        if extract_program_id(instruction, account_keys) != METEORA_DLMM_PROGRAM_ID:
            continue
        instruction_name = get_meteora_instruction_name(instruction)
        if is_target_instruction_name(instruction_name):
            claim_instruction_indexes.add(index)

    if not claim_instruction_indexes:
        return {}

    meta = transaction.get("meta", {})
    inner_groups = meta.get("innerInstructions", []) if isinstance(meta, dict) else []
    if not isinstance(inner_groups, list):
        return {}

    token_account_metadata = build_token_account_metadata(transaction)
    deltas_by_mint: Dict[str, Dict[str, int]] = {}
    native_lamports = 0
    for group in inner_groups:
        if not isinstance(group, dict):
            continue

        group_index = group.get("index")
        if group_index not in claim_instruction_indexes:
            continue

        for instruction in group.get("instructions", []) or []:
            if not isinstance(instruction, dict):
                continue

            add_positive_token_delta_from_instruction(
                instruction,
                deltas_by_mint=deltas_by_mint,
                token_account_metadata=token_account_metadata,
                owner_filter=owner_filter,
            )
            if owner_filter:
                native_lamports += extract_positive_system_transfer_lamports_from_instruction(
                    instruction, owner_filter
                )

    if owner_filter and native_lamports > 0:
        native_entry = deltas_by_mint.setdefault(NATIVE_SOL_MINT, {"amount": 0, "decimals": 9})
        native_entry["amount"] += native_lamports
        native_entry["decimals"] = 9

    return deltas_by_mint


def init_db(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS claims (
            signature TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            mint TEXT NOT NULL,
            amount INTEGER NOT NULL,
            decimals INTEGER NOT NULL,
            PRIMARY KEY (signature, mint)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS transactions_cache (
            signature TEXT PRIMARY KEY,
            block_time INTEGER,
            fetched_at INTEGER NOT NULL,
            tx_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_transactions_cache_block_time ON transactions_cache(block_time)"
    )
    connection.execute("CREATE INDEX IF NOT EXISTS idx_claims_timestamp ON claims(timestamp)")
    connection.commit()


def load_cached_transaction(
    connection: sqlite3.Connection, signature: str
) -> Optional[Dict[str, object]]:
    row = connection.execute(
        "SELECT tx_json FROM transactions_cache WHERE signature = ?",
        (signature,),
    ).fetchone()
    if not row:
        return None

    payload = row[0]
    if not isinstance(payload, str):
        return None

    try:
        parsed = json.loads(payload)
    except json.JSONDecodeError:
        # Delete corrupted cache row and fetch fresh data from RPC on this run.
        connection.execute("DELETE FROM transactions_cache WHERE signature = ?", (signature,))
        return None

    if isinstance(parsed, dict):
        return parsed
    return None


def upsert_transaction_cache(
    connection: sqlite3.Connection,
    signature: str,
    transaction: Dict[str, object],
) -> None:
    block_time_raw = transaction.get("blockTime")
    try:
        block_time = int(block_time_raw) if block_time_raw is not None else None
    except (TypeError, ValueError):
        block_time = None

    tx_json = json.dumps(transaction, separators=(",", ":"), ensure_ascii=False)
    fetched_at = int(time.time())
    connection.execute(
        """
        INSERT INTO transactions_cache (signature, block_time, fetched_at, tx_json)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(signature) DO UPDATE SET
            block_time = excluded.block_time,
            fetched_at = excluded.fetched_at,
            tx_json = excluded.tx_json
        """,
        (signature, block_time, fetched_at, tx_json),
    )


def get_transaction_with_cache(
    session: requests.Session,
    connection: sqlite3.Connection,
    signature: str,
) -> Tuple[Optional[Dict[str, object]], bool, bool]:
    cached = load_cached_transaction(connection, signature)
    if cached is not None:
        return cached, True, False

    transaction = fetch_transaction(session, signature)
    if transaction is not None:
        upsert_transaction_cache(connection, signature, transaction)
        return transaction, False, True
    return None, False, False


def replace_claim_rows(
    connection: sqlite3.Connection,
    signature: str,
    timestamp: int,
    deltas_by_mint: Dict[str, Dict[str, int]],
) -> int:
    # Idempotent replacement by signature: reruns will not duplicate or drift.
    connection.execute("DELETE FROM claims WHERE signature = ?", (signature,))

    rows = []
    for mint, details in deltas_by_mint.items():
        rows.append((signature, timestamp, mint, int(details["amount"]), int(details["decimals"])))

    if not rows:
        return 0

    connection.executemany(
        """
        INSERT INTO claims (signature, timestamp, mint, amount, decimals)
        VALUES (?, ?, ?, ?, ?)
        """,
        rows,
    )
    return len(rows)


def delete_claim_rows_for_signature(connection: sqlite3.Connection, signature: str) -> int:
    cursor = connection.execute("DELETE FROM claims WHERE signature = ?", (signature,))
    return max(cursor.rowcount or 0, 0)


def write_excluded_solscan_links(output_path: str, signatures: List[str]) -> None:
    seen: set[str] = set()
    unique_signatures: List[str] = []
    for signature in signatures:
        if signature and signature not in seen:
            seen.add(signature)
            unique_signatures.append(signature)

    with open(output_path, "w", encoding="utf-8") as output_file:
        for signature in unique_signatures:
            output_file.write(f"https://solscan.io/tx/{signature}\n")


def run_fetch(limit: int = 1000, max_pages: Optional[int] = None) -> None:
    started_at = time.time()
    session = requests.Session()
    connection = sqlite3.connect(DB_PATH)
    init_db(connection)

    processed_signatures = 0
    matched_signatures = 0
    stored_rows = 0
    rpc_errors = 0
    no_claim_signatures = 0
    claim_without_delta = 0
    mixed_claim_meteora = 0
    cache_hits = 0
    cache_misses = 0
    cache_writes = 0
    pruned_rows = 0
    excluded_signatures: List[str] = []

    max_pages_text = "all" if max_pages is None else str(max_pages)
    print(
        f"[start] wallet={USER_ACCOUNT} db={DB_PATH} "
        f"signature_limit={limit} max_pages={max_pages_text}"
    )

    try:
        for signature_info in iter_signatures_for_address(
            session, USER_ACCOUNT, limit=limit, max_pages=max_pages
        ):
            signature = signature_info.get("signature")
            if not isinstance(signature, str):
                continue

            processed_signatures += 1
            try:
                transaction, cache_hit, cache_write = get_transaction_with_cache(
                    session, connection, signature
                )
            except Exception as exc:  # noqa: BLE001
                rpc_errors += 1
                print(f"Skipping {signature}: {exc}")
            else:
                if cache_hit:
                    cache_hits += 1
                else:
                    cache_misses += 1
                if cache_write:
                    cache_writes += 1

                if not transaction:
                    no_claim_signatures += 1
                else:
                    classification = get_meteora_instruction_classification(transaction)
                    if classification["claim"] == 0:
                        no_claim_signatures += 1
                        pruned_rows += delete_claim_rows_for_signature(connection, signature)
                    else:
                        timestamp = transaction.get("blockTime") or signature_info.get("blockTime") or 0
                        deltas_by_mint = extract_claim_scoped_positive_token_deltas(
                            transaction, owner_filter=USER_ACCOUNT
                        )
                        if not deltas_by_mint and classification["non_claim"] == 0:
                            deltas_by_mint = extract_positive_token_deltas(
                                transaction, owner_filter=USER_ACCOUNT
                            )

                        if classification["non_claim"] > 0:
                            mixed_claim_meteora += 1

                        if not deltas_by_mint:
                            claim_without_delta += 1
                            excluded_signatures.append(signature)
                            pruned_rows += delete_claim_rows_for_signature(connection, signature)
                        else:
                            matched_signatures += 1
                            rows_written = replace_claim_rows(connection, signature, int(timestamp), deltas_by_mint)
                            stored_rows += rows_written

                            if matched_signatures <= 5 or matched_signatures % 25 == 0:
                                delta_preview = ", ".join(
                                    f"{mint[:6]}...:{details['amount']}"
                                    for mint, details in list(deltas_by_mint.items())[:3]
                                )
                                print(
                                    crayons.green(
                                        f"[match] signature={signature[:10]}... timestamp={int(timestamp)} "
                                        f"rows={rows_written} deltas={delta_preview}"
                                    )
                                )

            if processed_signatures % 250 == 0:
                connection.commit()
                elapsed = max(time.time() - started_at, 0.001)
                rate = processed_signatures / elapsed
                print(
                    f"[progress] processed={processed_signatures} matched={matched_signatures} "
                    f"stored_rows={stored_rows} no_claim={no_claim_signatures} "
                    f"claim_no_delta={claim_without_delta} rpc_errors={rpc_errors} "
                    f"mixed_claim_meteora={mixed_claim_meteora} "
                    f"cache_hits={cache_hits} cache_misses={cache_misses} cache_writes={cache_writes} "
                    f"pruned_rows={pruned_rows} "
                    f"rate={rate:.1f} sig/s"
                )
    finally:
        connection.commit()
        connection.close()
        session.close()
        try:
            write_excluded_solscan_links(EXCLUDED_TX_OUTPUT_PATH, excluded_signatures)
        except OSError as exc:
            print(f"[warn] failed_to_write_excluded_file path={EXCLUDED_TX_OUTPUT_PATH} error={exc}")

    elapsed = max(time.time() - started_at, 0.001)
    rate = processed_signatures / elapsed
    print(
        f"Done. Processed={processed_signatures} Matched={matched_signatures} "
        f"StoredRows={stored_rows} NoClaim={no_claim_signatures} "
        f"ClaimNoDelta={claim_without_delta} RpcErrors={rpc_errors} "
        f"MixedClaimMeteora={mixed_claim_meteora} "
        f"CacheHits={cache_hits} CacheMisses={cache_misses} CacheWrites={cache_writes} "
        f"PrunedRows={pruned_rows} "
        f"Elapsed={elapsed:.1f}s Rate={rate:.1f} sig/s"
    )
    print(
        f"Excluded claim tx links written to {EXCLUDED_TX_OUTPUT_PATH} "
        f"count={len(excluded_signatures)}"
    )


def inspect_signature(signature: str) -> None:
    session = requests.Session()
    try:
        transaction = fetch_transaction(session, signature)
    except Exception as exc:  # noqa: BLE001
        print(f"Failed to fetch {signature}: {exc}")
        session.close()
        return

    if not transaction:
        print(f"No transaction found for signature {signature}")
        session.close()
        return

    print(f"[inspect] signature={signature}")
    account_keys = build_account_key_lookup(transaction)
    for index, instruction in enumerate(iter_all_instructions(transaction)):
        program_id = extract_program_id(instruction, account_keys)
        if program_id == METEORA_DLMM_PROGRAM_ID:
            normalized_name = get_meteora_instruction_name(instruction)
            print(f"  meteora_instruction[{index}] normalized_name={normalized_name}")

    deltas_any_owner = extract_positive_token_deltas(transaction)
    deltas_user_owner = extract_positive_token_deltas(transaction, owner_filter=USER_ACCOUNT)
    deltas_claim_scoped_owner = extract_claim_scoped_positive_token_deltas(
        transaction, owner_filter=USER_ACCOUNT
    )
    classification = get_meteora_instruction_classification(transaction)
    print(
        "  meteora_classification="
        f"claim:{classification['claim']} non_claim:{classification['non_claim']} "
        f"unknown:{classification['unknown']} total:{classification['total']}"
    )
    print(f"  should_count_as_claim={should_count_as_claim_transaction(transaction)}")
    if not deltas_any_owner:
        print("  positive_token_deltas_any_owner=none")
    else:
        for mint, details in sorted(deltas_any_owner.items()):
            print(
                f"  delta_any_owner mint={mint} amount={details['amount']} decimals={details['decimals']}"
            )

    if not deltas_user_owner:
        print(f"  positive_token_deltas_owner_{USER_ACCOUNT}=none")
    else:
        for mint, details in sorted(deltas_user_owner.items()):
            print(
                f"  delta_owner_{USER_ACCOUNT} mint={mint} amount={details['amount']} "
                f"decimals={details['decimals']}"
            )

    if not deltas_claim_scoped_owner:
        print(f"  claim_scoped_token_deltas_owner_{USER_ACCOUNT}=none")
    else:
        for mint, details in sorted(deltas_claim_scoped_owner.items()):
            print(
                f"  claim_scoped_delta_owner_{USER_ACCOUNT} mint={mint} "
                f"amount={details['amount']} decimals={details['decimals']}"
            )

    session.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch Meteora claim history into SQLite.")
    parser.add_argument(
        "--inspect-signature",
        dest="inspect_signature",
        help="Fetch and inspect a single transaction signature for matcher debugging.",
    )
    args = parser.parse_args()

    if args.inspect_signature:
        inspect_signature(args.inspect_signature)
    else:
        run_fetch()
