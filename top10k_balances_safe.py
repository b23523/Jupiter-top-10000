# top10k_balances_safe.py
# Requirements: pip install aiohttp python-dateutil tqdm

import asyncio, aiohttp, json, os, time
from datetime import datetime, timedelta, timezone
from dateutil import parser
from tqdm import tqdm

RPC_URL = "https://api.mainnet-beta.solana.com"  # RPC endpoint
TARGET_ACCOUNT = "61DFfeTKM7trxYcPQCM78bJ794ddZprZpAwAnLiwTpYH"
DAYS = 7
PROGRESS_FILE = "progress.json"

MAX_PARALLEL = 3      # max concurrent requests
SLEEP_BETWEEN = 0.25  # 4 requests per second
MAX_RETRIES = 5

def load_progress():
    if os.path.exists(PROGRESS_FILE):
        with open(PROGRESS_FILE,"r") as f:
            return json.load(f)
    return {"before": None, "seen": [], "addresses": list()}

def save_progress(state):
    with open(PROGRESS_FILE,"w") as f:
        json.dump(state, f)

async def rpc_post(session, method, params, attempt=1):
    payload = {"jsonrpc":"2.0","id":1,"method":method,"params":params}
    try:
        async with session.post(RPC_URL, json=payload, timeout=60) as resp:
            if resp.status == 429:
                # too many requests → wait and retry
                await asyncio.sleep(2 * attempt)
                if attempt < MAX_RETRIES:
                    return await rpc_post(session, method, params, attempt+1)
                else:
                    return {}
            if resp.status >= 500:
                await asyncio.sleep(2 * attempt)
                if attempt < MAX_RETRIES:
                    return await rpc_post(session, method, params, attempt+1)
                else:
                    return {}
            return await resp.json()
    except Exception:
        await asyncio.sleep(2 * attempt)
        if attempt < MAX_RETRIES:
            return await rpc_post(session, method, params, attempt+1)
        else:
            return {}

async def fetch_signatures(session, before=None):
    params = [TARGET_ACCOUNT, {"limit":1000}]
    if before:
        params[1]["before"] = before
    res = await rpc_post(session, "getSignaturesForAddress", params)
    return res.get("result", [])

async def fetch_transaction(session, sig):
    res = await rpc_post(session, "getTransaction", [sig, {"encoding":"jsonParsed"}])
    return res.get("result")

async def get_balances_batch(session, addrs):
    res = await rpc_post(session, "getMultipleAccounts", [addrs, {"encoding":"base64"}])
    if "result" not in res:
        return []
    return res.get("result", {}).get("value", [])

async def main():
    state = load_progress()
    seen_sigs = set(state.get("seen", []))
    unique_addrs = set(state.get("addresses", []))
    before = state.get("before")

    cutoff_ts = datetime.now(timezone.utc) - timedelta(days=DAYS)

    async with aiohttp.ClientSession() as session:
        while True:
            sigs = await fetch_signatures(session, before)
            if not sigs:
                break
            stop = False
            batch_sigs = []
            for s in sigs:
                if s["signature"] in seen_sigs:
                    continue
                ts = datetime.fromtimestamp(s.get("blockTime",0), tz=timezone.utc)
                if ts < cutoff_ts:
                    stop = True
                    break
                batch_sigs.append(s["signature"])
                seen_sigs.add(s["signature"])

            # process batch
            sem = asyncio.Semaphore(MAX_PARALLEL)
            async def safe_tx(sig):
                async with sem:
                    await asyncio.sleep(SLEEP_BETWEEN)
                    return await fetch_transaction(session, sig)

            txs = []
            for i in range(0, len(batch_sigs), MAX_PARALLEL):
                chunk = batch_sigs[i:i+MAX_PARALLEL]
                results = await asyncio.gather(*[safe_tx(sig) for sig in chunk])
                txs.extend(results)

            for tx in txs:
                if not tx: continue
                ts = tx.get("blockTime")
                if ts and datetime.fromtimestamp(ts, tz=timezone.utc) < cutoff_ts:
                    continue
                if "transaction" in tx and "message" in tx["transaction"]:
                    keys = tx["transaction"]["message"].get("accountKeys", [])
                    for k in keys:
                        addr = k["pubkey"] if isinstance(k, dict) else k
                        if addr:
                            unique_addrs.add(addr)
                meta = tx.get("meta", {})
                ptb = meta.get("preTokenBalances", []) + meta.get("postTokenBalances", [])
                for tb in ptb:
                    if tb.get("owner"):
                        unique_addrs.add(tb["owner"])

            before = sigs[-1]["signature"]
            state = {"before": before, "seen": list(seen_sigs), "addresses": list(unique_addrs)}
            save_progress(state)

            if stop:
                break

        print(f"Unique addresses found: {len(unique_addrs)}")

        # Fetch balances
        balances = {}
        addrs = list(unique_addrs)
        batch_size = 50  # conservative for public RPC
        for i in tqdm(range(0, len(addrs), batch_size), desc="Balances"):
            batch = addrs[i:i+batch_size]
            await asyncio.sleep(SLEEP_BETWEEN)
            result = await get_balances_batch(session, batch)
            for addr, acc in zip(batch, result):
                lamports = acc.get("lamports") if acc else 0
                balances[addr] = (lamports or 0) / 1e9
            # save progress every 1000 addresses
            if i % 1000 == 0:
                save_progress({"before": before, "seen": list(seen_sigs), "addresses": list(unique_addrs)})

        sorted_addrs = sorted(balances.items(), key=lambda x: x[1], reverse=True)
        with open("balances_top_all.csv","w") as f:
            f.write("rank,address,sol_balance\n")
            for idx,(addr,bal) in enumerate(sorted_addrs, start=1):
                f.write(f"{idx},{addr},{bal:.9f}\n")

        if len(sorted_addrs) >= 10000:
            threshold = sorted_addrs[9999][1]
            print(f"To reach the top-10000, balance must be ≥ {threshold:.9f} SOL")
        else:
            print(f"Addresses less than 10000, minimum balance: {sorted_addrs[-1][1]:.9f} SOL")

if __name__ == "__main__":
    asyncio.run(main())
