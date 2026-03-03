# Meteora Claims Calendar

Flask app that shows Meteora LP fee/reward claim history in a monthly calendar view.

<img src="docs/meteora-calendar.png" />

## What It Does
- Fetches Meteora claim transactions for one Solana wallet.
- Stores normalized claim rows in `meteora.db` (`claims` and `transactions_cache` tables).
- Renders:
  - `/` monthly calendar with per-day token totals and USD estimates
  - `/excluded` review page for signatures written to `excluded.txt`

## Quick Start
```bash
pyenv local 3.12
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp config.example.py config.py
```

Edit `config.py`:
```python
RPC_URL = "https://your-solana-rpc-endpoint"
USER_ACCOUNT = "YourWalletPubkey"
```

## Fetch Data
```bash
python fetch.py
```

Optional debug for one transaction:
```bash
python fetch.py --inspect-signature <SOLANA_TX_SIGNATURE>
```

## Run Web App
```bash
python app.py
```

Open [http://127.0.0.1:5026](http://127.0.0.1:5026).

## Notes
- `config.py`, `meteora.db`, and `excluded.txt` are ignored by git.
- Token price lookups use DexScreener. Memcached is optional (`MEMCACHED_HOST`, `MEMCACHED_PORT`).
