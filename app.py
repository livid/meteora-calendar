import calendar
import hashlib
import json
import os
import socket
import sqlite3
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set, Tuple

import requests
from flask import Flask, jsonify, render_template, request

import fetch as fetch_logic

DB_PATH = "meteora.db"
EXCLUDED_TX_OUTPUT_PATH = "excluded.txt"
DEXSCREENER_TOKEN_URL = "https://api.dexscreener.com/tokens/v1/solana/{mint}"
NATIVE_SOL_MINT = "So11111111111111111111111111111111111111112"
KNOWN_SYMBOL_BY_MINT = {
    NATIVE_SOL_MINT: "SOL",
}
MEMCACHE_KEY_PREFIX = "dex:token:v1:solana:"
MEMCACHE_TTL_SECONDS = 600
DAY_GRID_MEMCACHE_KEY_PREFIX = "calendar:day-grid:v1:"
CURRENT_MONTH_DAY_GRID_TTL_SECONDS = 30
PAST_MONTH_DAY_GRID_TTL_SECONDS = 600
MEMCACHED_HOST = os.getenv("MEMCACHED_HOST", "127.0.0.1")
FETCH_SIGNATURE_LIMIT = 1000
FETCH_MAX_PAGES = 1
FETCH_INTERVAL_SECONDS = 60
try:
    MEMCACHED_PORT = int(os.getenv("MEMCACHED_PORT", "11211"))
except ValueError:
    MEMCACHED_PORT = 11211

app = Flask(__name__)
fetch_worker_lock = threading.Lock()
fetch_worker_thread: Optional[threading.Thread] = None


def run_periodic_fetch() -> None:
    while True:
        started_at = time.time()
        try:
            fetch_logic.run_fetch(limit=FETCH_SIGNATURE_LIMIT, max_pages=FETCH_MAX_PAGES)
        except Exception as exc:  # noqa: BLE001
            print(f"[fetch-scheduler] fetch failed: {exc}")

        elapsed = max(time.time() - started_at, 0.0)
        sleep_seconds = max(FETCH_INTERVAL_SECONDS - elapsed, 0.0)
        print(f"[fetch-scheduler] sleeping={sleep_seconds:.1f}s")
        time.sleep(sleep_seconds)


def ensure_fetch_worker_started() -> None:
    global fetch_worker_thread
    with fetch_worker_lock:
        if fetch_worker_thread is not None and fetch_worker_thread.is_alive():
            return

        fetch_worker_thread = threading.Thread(
            target=run_periodic_fetch,
            name="meteora-fetch-worker",
            daemon=True,
        )
        fetch_worker_thread.start()
        print(
            "[fetch-scheduler] started "
            f"(interval={FETCH_INTERVAL_SECONDS}s page_limit={FETCH_SIGNATURE_LIMIT})"
        )


def should_start_fetch_worker(debug_mode: bool) -> bool:
    if not debug_mode:
        return True
    return os.getenv("WERKZEUG_RUN_MAIN") == "true"


class MemcachedClient:
    def __init__(self, host: str, port: int, timeout: float = 1.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout

    def get(self, key: str) -> Optional[str]:
        try:
            with socket.create_connection((self.host, self.port), timeout=self.timeout) as sock:
                sock.sendall(f"get {key}\r\n".encode("utf-8"))
                stream = sock.makefile("rb")
                header = stream.readline()
                if not header or header == b"END\r\n":
                    return None
                if not header.startswith(b"VALUE "):
                    return None

                parts = header.split()
                if len(parts) < 4:
                    return None

                value_size = int(parts[3])
                payload = stream.read(value_size)
                stream.readline()  # trailing CRLF after payload

                while True:
                    line = stream.readline()
                    if not line or line == b"END\r\n":
                        break

                return payload.decode("utf-8")
        except (OSError, ValueError):
            return None

    def set(self, key: str, value: str, ttl_seconds: int) -> bool:
        encoded = value.encode("utf-8")
        command = (
            f"set {key} 0 {ttl_seconds} {len(encoded)}\r\n".encode("utf-8")
            + encoded
            + b"\r\n"
        )
        try:
            with socket.create_connection((self.host, self.port), timeout=self.timeout) as sock:
                sock.sendall(command)
                response = sock.recv(64)
                return response.startswith(b"STORED")
        except OSError:
            return False


def parse_int(value: str, fallback: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return fallback


def parse_year_month(args) -> Tuple[int, int]:
    now = datetime.now(timezone.utc)
    year = parse_int(args.get("year"), now.year)
    month = parse_int(args.get("month"), now.month)

    if year < 2000 or year > 2100:
        year = now.year
    if month < 1 or month > 12:
        month = now.month
    return year, month


def month_timestamp_bounds(year: int, month: int) -> Tuple[int, int]:
    month_start = datetime(year, month, 1, tzinfo=timezone.utc)
    if month == 12:
        next_month_start = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        next_month_start = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    return int(month_start.timestamp()), int(next_month_start.timestamp())


def fetch_rows_for_month(year: int, month: int) -> List[sqlite3.Row]:
    start_ts, end_ts = month_timestamp_bounds(year, month)

    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    try:
        return connection.execute(
            """
            SELECT signature, timestamp, mint, amount, decimals
            FROM claims
            WHERE timestamp >= ? AND timestamp < ?
            ORDER BY timestamp DESC, signature
            """,
            (start_ts, end_ts),
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    finally:
        connection.close()


def build_month_data_version(rows: List[sqlite3.Row]) -> str:
    digest = hashlib.sha256()
    normalized_rows: List[Tuple[int, str, str, int, int]] = []
    for row in rows:
        normalized_rows.append(
            (
                int(row["timestamp"]),
                str(row["signature"]),
                str(row["mint"]),
                int(row["amount"]),
                int(row["decimals"]),
            )
        )

    for timestamp, signature, mint, amount, decimals in sorted(normalized_rows):
        digest.update(f"{timestamp}|{signature}|{mint}|{amount}|{decimals}\n".encode("utf-8"))

    return digest.hexdigest()


def parse_excluded_signature_line(line: str) -> Optional[str]:
    text = line.strip()
    if not text:
        return None

    if "solscan.io/tx/" in text:
        text = text.split("solscan.io/tx/", 1)[1]

    text = text.strip().strip("/")
    if "?" in text:
        text = text.split("?", 1)[0]
    if "#" in text:
        text = text.split("#", 1)[0]

    return text or None


def load_excluded_signatures(path: str = EXCLUDED_TX_OUTPUT_PATH) -> List[str]:
    if not os.path.exists(path):
        return []

    signatures: List[str] = []
    seen: Set[str] = set()
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            signature = parse_excluded_signature_line(line)
            if not signature or signature in seen:
                continue
            seen.add(signature)
            signatures.append(signature)
    return signatures


def fetch_cached_transactions_by_signatures(
    signatures: List[str],
) -> Dict[str, Dict[str, object]]:
    if not signatures:
        return {}

    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    transactions: Dict[str, Dict[str, object]] = {}
    try:
        chunk_size = 400
        for start in range(0, len(signatures), chunk_size):
            chunk = signatures[start : start + chunk_size]
            placeholders = ",".join("?" for _ in chunk)
            rows = connection.execute(
                f"""
                SELECT signature, block_time, tx_json
                FROM transactions_cache
                WHERE signature IN ({placeholders})
                """,
                chunk,
            ).fetchall()

            for row in rows:
                signature = str(row["signature"])
                payload = row["tx_json"]
                if not isinstance(payload, str):
                    continue

                try:
                    transaction = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if not isinstance(transaction, dict):
                    continue

                block_time_raw = transaction.get("blockTime")
                if block_time_raw is None:
                    block_time_raw = row["block_time"]
                try:
                    block_time = int(block_time_raw) if block_time_raw is not None else None
                except (TypeError, ValueError):
                    block_time = None

                transactions[signature] = {
                    "transaction": transaction,
                    "block_time": block_time,
                }
    except sqlite3.OperationalError:
        return {}
    finally:
        connection.close()

    return transactions


def format_delta_items(
    deltas_by_mint: Dict[str, Dict[str, int]], token_meta_map: Dict[str, Dict[str, object]]
) -> List[Dict[str, object]]:
    output: List[Dict[str, object]] = []
    for mint, details in sorted(deltas_by_mint.items(), key=lambda item: item[0]):
        amount = int(details.get("amount", 0))
        decimals = int(details.get("decimals", 0))
        symbol = str(token_meta_map.get(mint, {}).get("symbol", short_address(mint)))
        display_decimals = display_decimals_for_symbol(symbol)
        output.append(
            {
                "mint": mint,
                "mint_short": short_address(mint),
                "symbol": symbol,
                "amount": amount,
                "decimals": decimals,
                "amount_text": format_token_amount(amount, decimals, display_decimals),
            }
        )
    return output


def extract_meteora_instruction_rows(
    transaction: Dict[str, object], token_meta_map: Dict[str, Dict[str, object]]
) -> List[Dict[str, object]]:
    account_keys = fetch_logic.build_account_key_lookup(transaction)
    tx_obj = transaction.get("transaction", {})
    message = tx_obj.get("message", {}) if isinstance(tx_obj, dict) else {}
    top_level_instructions = message.get("instructions", []) or []
    if not isinstance(top_level_instructions, list):
        return []

    inner_deltas_by_index: Dict[int, Dict[str, Dict[str, int]]] = {}
    token_account_metadata = fetch_logic.build_token_account_metadata(transaction)
    meta = transaction.get("meta", {})
    inner_groups = meta.get("innerInstructions", []) if isinstance(meta, dict) else []
    if isinstance(inner_groups, list):
        for group in inner_groups:
            if not isinstance(group, dict):
                continue

            index = group.get("index")
            if not isinstance(index, int):
                continue

            deltas_by_mint: Dict[str, Dict[str, int]] = {}
            native_lamports = 0
            for instruction in group.get("instructions", []) or []:
                if not isinstance(instruction, dict):
                    continue

                fetch_logic.add_positive_token_delta_from_instruction(
                    instruction,
                    deltas_by_mint=deltas_by_mint,
                    token_account_metadata=token_account_metadata,
                    owner_filter=fetch_logic.USER_ACCOUNT,
                )
                native_lamports += fetch_logic.extract_positive_system_transfer_lamports_from_instruction(
                    instruction, fetch_logic.USER_ACCOUNT
                )

            if native_lamports > 0:
                sol_entry = deltas_by_mint.setdefault(
                    NATIVE_SOL_MINT, {"amount": 0, "decimals": 9}
                )
                sol_entry["amount"] += native_lamports
                sol_entry["decimals"] = 9

            inner_deltas_by_index[index] = deltas_by_mint

    output: List[Dict[str, object]] = []
    for index, instruction in enumerate(top_level_instructions):
        if not isinstance(instruction, dict):
            continue

        program_id = fetch_logic.extract_program_id(instruction, account_keys)
        if program_id != fetch_logic.METEORA_DLMM_PROGRAM_ID:
            continue

        instruction_name = fetch_logic.get_meteora_instruction_name(instruction) or "unknown"
        output.append(
            {
                "index": index,
                "name": instruction_name,
                "is_claim": fetch_logic.is_target_instruction_name(instruction_name),
                "deltas": format_delta_items(
                    inner_deltas_by_index.get(index, {}),
                    token_meta_map=token_meta_map,
                ),
            }
        )

    return output


def build_excluded_review_rows(
    signatures: List[str],
    cached_transactions: Dict[str, Dict[str, object]],
    token_meta_map: Dict[str, Dict[str, object]],
) -> Tuple[List[Dict[str, object]], int]:
    rows: List[Dict[str, object]] = []
    missing_count = 0

    for signature in signatures:
        entry = cached_transactions.get(signature)
        if not entry:
            missing_count += 1
            rows.append(
                {
                    "signature": signature,
                    "signature_short": short_address(signature, front=8, back=8),
                    "has_transaction": False,
                    "time_text": "missing in transactions_cache",
                    "classification": {"claim": 0, "non_claim": 0, "unknown": 0, "total": 0},
                    "instructions": [],
                    "wallet_deltas": [],
                    "claim_scoped_deltas": [],
                }
            )
            continue

        transaction = entry.get("transaction")
        if not isinstance(transaction, dict):
            missing_count += 1
            rows.append(
                {
                    "signature": signature,
                    "signature_short": short_address(signature, front=8, back=8),
                    "has_transaction": False,
                    "time_text": "invalid cached transaction payload",
                    "classification": {"claim": 0, "non_claim": 0, "unknown": 0, "total": 0},
                    "instructions": [],
                    "wallet_deltas": [],
                    "claim_scoped_deltas": [],
                }
            )
            continue

        block_time_raw = entry.get("block_time")
        try:
            block_time = int(block_time_raw) if block_time_raw is not None else None
        except (TypeError, ValueError):
            block_time = None

        if block_time and block_time > 0:
            time_text = datetime.fromtimestamp(block_time, tz=timezone.utc).strftime(
                "%Y-%m-%d %H:%M UTC"
            )
        else:
            time_text = "unknown"

        classification = fetch_logic.get_meteora_instruction_classification(transaction)
        wallet_deltas = fetch_logic.extract_positive_token_deltas(
            transaction, owner_filter=fetch_logic.USER_ACCOUNT
        )
        claim_scoped_deltas = fetch_logic.extract_claim_scoped_positive_token_deltas(
            transaction, owner_filter=fetch_logic.USER_ACCOUNT
        )

        rows.append(
            {
                "signature": signature,
                "signature_short": short_address(signature, front=8, back=8),
                "has_transaction": True,
                "time_text": time_text,
                "classification": classification,
                "instructions": extract_meteora_instruction_rows(transaction, token_meta_map),
                "wallet_deltas": format_delta_items(wallet_deltas, token_meta_map),
                "claim_scoped_deltas": format_delta_items(claim_scoped_deltas, token_meta_map),
            }
        )

    return rows, missing_count


def display_decimals_for_symbol(symbol: str) -> int:
    if symbol.lower() == "cbbtc":
        return 6
    return 2


def format_token_amount(raw_amount: int, token_decimals: int, display_decimals: int) -> str:
    raw_amount = int(raw_amount)
    token_decimals = max(int(token_decimals), 0)
    display_decimals = max(int(display_decimals), 0)

    sign = "-" if raw_amount < 0 else ""
    amount_abs = abs(raw_amount)

    if token_decimals >= display_decimals:
        divisor = 10 ** (token_decimals - display_decimals)
        rounded = (amount_abs + (divisor // 2)) // divisor
    else:
        rounded = amount_abs * (10 ** (display_decimals - token_decimals))

    if display_decimals == 0:
        return f"{sign}{rounded}"

    scale = 10**display_decimals
    whole, fraction = divmod(rounded, scale)
    return f"{sign}{whole}.{fraction:0{display_decimals}d}"


def add_thousands_separator(value: str) -> str:
    text = str(value)
    sign = ""
    if text.startswith("-"):
        sign = "-"
        text = text[1:]

    try:
        if "." in text:
            whole, fraction = text.split(".", 1)
            return f"{sign}{int(whole):,}.{fraction}"
        return f"{sign}{int(text):,}"
    except ValueError:
        return value


def short_address(address: str, front: int = 4, back: int = 4) -> str:
    if len(address) <= front + back + 3:
        return address
    return f"{address[:front]}...{address[-back:]}"


def memcache_key_for_mint(mint: str) -> str:
    return f"{MEMCACHE_KEY_PREFIX}{mint}"


def day_grid_memcache_key(year: int, month: int, day: int) -> str:
    return f"{DAY_GRID_MEMCACHE_KEY_PREFIX}{year:04d}-{month:02d}-{day:02d}"


def day_grid_ttl_seconds(year: int, month: int) -> int:
    now = datetime.now(timezone.utc)
    if (year, month) < (now.year, now.month):
        return PAST_MONTH_DAY_GRID_TTL_SECONDS
    return CURRENT_MONTH_DAY_GRID_TTL_SECONDS


def safe_float(value: object) -> Optional[float]:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def format_usd_total(value: Optional[float]) -> str:
    if value is None:
        return "n/a"
    return f"${value:,.2f}"


def raw_amount_to_ui(raw_amount: int, decimals: int) -> float:
    if decimals <= 0:
        return float(raw_amount)
    return float(raw_amount) / (10**decimals)


def parse_dexscreener_payload(payload: object) -> List[Dict[str, object]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        pairs = payload.get("pairs")
        if isinstance(pairs, list):
            return [item for item in pairs if isinstance(item, dict)]
    return []


def pair_liquidity_usd(pair: Dict[str, object]) -> float:
    liquidity = pair.get("liquidity", {})
    if not isinstance(liquidity, dict):
        return 0.0
    value = safe_float(liquidity.get("usd"))
    return value if value is not None else 0.0


def pick_best_pair_for_mint(mint: str, pairs: List[Dict[str, object]]) -> Optional[Dict[str, object]]:
    if not pairs:
        return None

    base_matches = []
    for pair in pairs:
        base_token = pair.get("baseToken", {})
        if isinstance(base_token, dict) and base_token.get("address") == mint:
            base_matches.append(pair)

    candidates = base_matches if base_matches else pairs
    return max(candidates, key=pair_liquidity_usd)


def fetch_dexscreener_payload(
    session: requests.Session, memcached: MemcachedClient, mint: str
) -> List[Dict[str, object]]:
    cache_key = memcache_key_for_mint(mint)
    cached = memcached.get(cache_key)
    if cached:
        try:
            cached_payload = json.loads(cached)
            return parse_dexscreener_payload(cached_payload)
        except json.JSONDecodeError:
            pass

    try:
        response = session.get(DEXSCREENER_TOKEN_URL.format(mint=mint), timeout=10)
        if response.status_code != 200:
            return []
    except requests.RequestException:
        return []

    payload_text = response.text
    try:
        payload = response.json()
    except ValueError:
        return []

    memcached.set(cache_key, payload_text, MEMCACHE_TTL_SECONDS)
    return parse_dexscreener_payload(payload)


def fetch_token_meta_map(mints: Set[str]) -> Dict[str, Dict[str, object]]:
    token_meta: Dict[str, Dict[str, object]] = {}
    if not mints:
        return token_meta

    memcached = MemcachedClient(MEMCACHED_HOST, MEMCACHED_PORT)
    session = requests.Session()

    try:
        for mint in sorted(mints):
            symbol = KNOWN_SYMBOL_BY_MINT.get(mint, short_address(mint))
            price_usd: Optional[float] = None

            pairs = fetch_dexscreener_payload(session, memcached, mint)
            best_pair = pick_best_pair_for_mint(mint, pairs)
            if best_pair:
                base_token = best_pair.get("baseToken", {})
                if isinstance(base_token, dict):
                    base_symbol = base_token.get("symbol")
                    if isinstance(base_symbol, str) and base_symbol.strip():
                        symbol = base_symbol.strip()

                price_usd = safe_float(best_pair.get("priceUsd"))

            token_meta[mint] = {"symbol": symbol, "price_usd": price_usd}
    finally:
        session.close()

    return token_meta


def build_default_token_meta_map(mints: Set[str]) -> Dict[str, Dict[str, object]]:
    token_meta: Dict[str, Dict[str, object]] = {}
    for mint in sorted(mints):
        token_meta[mint] = {
            "symbol": KNOWN_SYMBOL_BY_MINT.get(mint, short_address(mint)),
            "price_usd": None,
        }
    return token_meta


def get_shared_token_meta_map(mints: Set[str]) -> Dict[str, Dict[str, object]]:
    if not mints:
        return {}
    try:
        return fetch_token_meta_map(mints)
    except Exception:
        return build_default_token_meta_map(mints)


def build_day_entry(
    day_rows: List[sqlite3.Row], token_meta_map: Dict[str, Dict[str, object]]
) -> Dict[str, object]:
    totals_by_mint = defaultdict(lambda: {"amount": 0, "decimals": 0})
    transactions_by_signature = {}

    for row in day_rows:
        signature = str(row["signature"])
        timestamp = int(row["timestamp"])
        mint = str(row["mint"])
        amount = int(row["amount"])
        decimals = int(row["decimals"])
        symbol = str(token_meta_map.get(mint, {}).get("symbol", short_address(mint)))
        display_decimals = display_decimals_for_symbol(symbol)

        total_entry = totals_by_mint[mint]
        total_entry["amount"] += amount
        total_entry["decimals"] = decimals
        total_entry["mint"] = mint

        tx_entry = transactions_by_signature.setdefault(
            signature,
            {"timestamp": timestamp, "claims": []},
        )
        tx_entry["claims"].append(
            {
                "mint": mint,
                "mint_short": short_address(mint),
                "symbol": symbol,
                "amount": amount,
                "amount_text": format_token_amount(amount, decimals, display_decimals),
                "decimals": decimals,
            }
        )

    totals = []
    day_total_usd = 0.0
    has_day_price = False
    for mint, entry in totals_by_mint.items():
        symbol = str(token_meta_map.get(mint, {}).get("symbol", short_address(mint)))
        display_decimals = display_decimals_for_symbol(symbol)
        price_usd = safe_float(token_meta_map.get(mint, {}).get("price_usd"))
        usd_total = None
        if price_usd is not None:
            usd_total = raw_amount_to_ui(entry["amount"], entry["decimals"]) * price_usd
            has_day_price = True
            day_total_usd += usd_total

        totals.append(
            {
                "mint": mint,
                "mint_short": short_address(mint),
                "symbol": symbol,
                "amount": entry["amount"],
                "amount_text": format_token_amount(entry["amount"], entry["decimals"], display_decimals),
                "usd_value": usd_total,
                "usd_text": format_usd_total(usd_total),
                "decimals": entry["decimals"],
            }
        )

    totals.sort(
        key=lambda item: (
            item["usd_value"] is None,
            -(item["usd_value"] if item["usd_value"] is not None else 0.0),
            str(item["symbol"]).lower(),
        )
    )

    transactions = []
    tx_items = sorted(
        transactions_by_signature.items(),
        key=lambda item: item[1]["timestamp"],
        reverse=True,
    )
    for signature, tx in tx_items:
        claims = sorted(tx["claims"], key=lambda claim: (claim["mint"], -claim["amount"]))
        tx_time = datetime.fromtimestamp(tx["timestamp"], tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        transactions.append(
            {
                "signature": signature,
                "signature_short": short_address(signature, front=8, back=8),
                "timestamp": tx["timestamp"],
                "time_text": tx_time,
                "claims": claims,
            }
        )

    return {
        "totals": totals,
        "transactions": transactions,
        "day_total_usd_text": format_usd_total(day_total_usd if has_day_price else None),
    }


def build_day_data(
    rows: List[sqlite3.Row],
    token_meta_map: Dict[str, Dict[str, object]],
    year: int,
    month: int,
    memcached: MemcachedClient,
) -> Dict[int, Dict[str, object]]:
    day_rows = defaultdict(list)
    for row in rows:
        timestamp = int(row["timestamp"])
        day = datetime.fromtimestamp(timestamp, tz=timezone.utc).day
        day_rows[day].append(row)

    ttl_seconds = day_grid_ttl_seconds(year, month)
    output: Dict[int, Dict[str, object]] = {}

    for day in sorted(day_rows.keys()):
        cache_key = day_grid_memcache_key(year, month, day)
        cached = memcached.get(cache_key)
        if cached:
            try:
                cached_entry = json.loads(cached)
                if isinstance(cached_entry, dict):
                    output[day] = cached_entry
                    continue
            except json.JSONDecodeError:
                pass

        day_entry = build_day_entry(day_rows[day], token_meta_map)
        output[day] = day_entry
        memcached.set(cache_key, json.dumps(day_entry), ttl_seconds)

    return output


def calculate_month_total_usd(
    rows: List[sqlite3.Row], token_meta_map: Dict[str, Dict[str, object]]
) -> Optional[float]:
    total_usd = 0.0
    has_price = False

    for row in rows:
        mint = str(row["mint"])
        amount = int(row["amount"])
        decimals = int(row["decimals"])

        price_usd = safe_float(token_meta_map.get(mint, {}).get("price_usd"))
        if price_usd is None:
            continue

        has_price = True
        total_usd += raw_amount_to_ui(amount, decimals) * price_usd

    if not has_price:
        return None
    return total_usd


def build_month_totals(
    rows: List[sqlite3.Row], token_meta_map: Dict[str, Dict[str, object]]
) -> List[Dict[str, object]]:
    totals_by_mint = defaultdict(lambda: {"amount": 0, "decimals": 0})

    for row in rows:
        mint = str(row["mint"])
        if not mint:
            continue

        entry = totals_by_mint[mint]
        entry["amount"] += int(row["amount"])
        entry["decimals"] = int(row["decimals"])

    totals: List[Dict[str, object]] = []
    for mint, entry in totals_by_mint.items():
        symbol = str(token_meta_map.get(mint, {}).get("symbol", short_address(mint)))
        display_decimals = display_decimals_for_symbol(symbol)
        price_usd = safe_float(token_meta_map.get(mint, {}).get("price_usd"))
        usd_total = None
        if price_usd is not None:
            usd_total = raw_amount_to_ui(entry["amount"], entry["decimals"]) * price_usd
        totals.append(
            {
                "mint": mint,
                "mint_short": short_address(mint),
                "symbol": symbol,
                "amount": entry["amount"],
                "amount_text": add_thousands_separator(
                    format_token_amount(entry["amount"], entry["decimals"], display_decimals)
                ),
                "usd_value": usd_total,
                "usd_text": format_usd_total(usd_total),
                "decimals": entry["decimals"],
            }
        )

    totals.sort(
        key=lambda item: (
            item["usd_value"] is None,
            -(item["usd_value"] if item["usd_value"] is not None else 0.0),
            str(item["symbol"]).lower(),
        )
    )

    return totals


def month_navigation(year: int, month: int) -> Dict[str, int]:
    if month == 1:
        prev_year, prev_month = year - 1, 12
    else:
        prev_year, prev_month = year, month - 1

    if month == 12:
        next_year, next_month = year + 1, 1
    else:
        next_year, next_month = year, month + 1

    return {
        "prev_year": prev_year,
        "prev_month": prev_month,
        "next_year": next_year,
        "next_month": next_month,
    }


def month_average_divisors(year: int, month: int) -> Tuple[float, float]:
    now = datetime.now(timezone.utc)
    if (year, month) == (now.year, now.month):
        # For current UTC month, average against elapsed UTC day/hour windows.
        elapsed_days = max(now.day, 1)
        elapsed_hours = max(((now.day - 1) * 24) + now.hour + 1, 1)
        return float(elapsed_days), float(elapsed_hours)

    days_in_month = calendar.monthrange(year, month)[1]
    return float(days_in_month), float(days_in_month * 24)


@app.route("/")
def index():
    year, month = parse_year_month(request.args)
    rows = fetch_rows_for_month(year, month)
    month_data_version = build_month_data_version(rows)
    excluded_count = len(load_excluded_signatures())
    mints = {str(row["mint"]) for row in rows if row["mint"]}
    token_meta_map = get_shared_token_meta_map(mints)
    memcached = MemcachedClient(MEMCACHED_HOST, MEMCACHED_PORT)
    day_data = build_day_data(rows, token_meta_map, year, month, memcached)
    month_total_usd = calculate_month_total_usd(rows, token_meta_map)
    month_totals = build_month_totals(rows, token_meta_map)
    daily_divisor, hourly_divisor = month_average_divisors(year, month)
    month_daily_avg_usd: Optional[float] = None
    month_hourly_avg_usd: Optional[float] = None
    if month_total_usd is not None:
        month_daily_avg_usd = month_total_usd / daily_divisor
        month_hourly_avg_usd = month_total_usd / hourly_divisor

    calendar_grid = calendar.Calendar(firstweekday=6).monthdayscalendar(year, month)
    month_title = datetime(year, month, 1, tzinfo=timezone.utc).strftime("%B %Y")
    nav = month_navigation(year, month)

    return render_template(
        "index.html",
        month_title=month_title,
        year=year,
        month=month,
        weekday_names=["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"],
        calendar_grid=calendar_grid,
        day_data=day_data,
        row_count=len(rows),
        excluded_count=excluded_count,
        month_data_version=month_data_version,
        month_total_usd_text=format_usd_total(month_total_usd),
        month_daily_avg_usd_text=format_usd_total(month_daily_avg_usd),
        month_hourly_avg_usd_text=format_usd_total(month_hourly_avg_usd),
        month_totals=month_totals,
        **nav,
    )


@app.route("/api/month-version")
def month_version():
    year, month = parse_year_month(request.args)
    client_version = str(request.args.get("version") or "")

    rows = fetch_rows_for_month(year, month)
    current_version = build_month_data_version(rows)
    has_new_data = bool(client_version and client_version != current_version)

    response = jsonify(
        {
            "year": year,
            "month": month,
            "version": current_version,
            "has_new_data": has_new_data,
        }
    )
    response.headers["Cache-Control"] = "no-store"
    return response


@app.route("/excluded")
def excluded():
    signatures = load_excluded_signatures()
    cached_transactions = fetch_cached_transactions_by_signatures(signatures)

    mints: Set[str] = set()
    for entry in cached_transactions.values():
        transaction = entry.get("transaction")
        if not isinstance(transaction, dict):
            continue

        wallet_deltas = fetch_logic.extract_positive_token_deltas(
            transaction, owner_filter=fetch_logic.USER_ACCOUNT
        )
        claim_scoped_deltas = fetch_logic.extract_claim_scoped_positive_token_deltas(
            transaction, owner_filter=fetch_logic.USER_ACCOUNT
        )
        mints.update(wallet_deltas.keys())
        mints.update(claim_scoped_deltas.keys())

    token_meta_map = get_shared_token_meta_map(mints)
    rows, missing_count = build_excluded_review_rows(signatures, cached_transactions, token_meta_map)

    return render_template(
        "excluded.html",
        excluded_rows=rows,
        excluded_count=len(signatures),
        cache_row_count=len(cached_transactions),
        missing_count=missing_count,
    )


if __name__ == "__main__":
    debug_mode = True
    if should_start_fetch_worker(debug_mode):
        ensure_fetch_worker_started()
    app.run(host="0.0.0.0", debug=debug_mode, port=5026)
