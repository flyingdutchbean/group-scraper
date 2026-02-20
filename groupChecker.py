import argparse
import asyncio
import aiohttp
import json
import os
from pathlib import Path
from collections import defaultdict
from tqdm import tqdm
from colorama import Fore, Back, Style

BASE_GROUPS_URL = "https://groups.roblox.com"
MAX_CONCURRENCY = 5
MAX_RETRIES = 5
BACKOFF_BASE = 0.5
USER_AGENT = "RobloxGroupIntersect/5.0"
DISCORD_LIMIT = 1900

# Default home group
DEFAULT_HOME_GROUP = 1081098751  # change this if you want

# -------------------------
# Clearer
# -------------------------
def clearTerminal():
    import os
    os.system('cls' if os.name == 'nt' else 'clear')

# -------------------------
# HTTP Helper
# -------------------------
async def fetch_json(session, url, params=None):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            async with session.get(url, params=params) as resp:
                text = await resp.text()
                try:
                    data = json.loads(text)
                except Exception:
                    data = None

                if resp.status == 200:
                    return data

                if resp.status in (429, 500, 502, 503):
                    wait = BACKOFF_BASE * (2 ** (attempt - 1))
                    await asyncio.sleep(wait)
                    continue

                raise RuntimeError(f"{resp.status} error for {url}: {text}")

        except aiohttp.ClientError:
            wait = BACKOFF_BASE * (2 ** (attempt - 1))
            await asyncio.sleep(wait)

    raise RuntimeError(f"Failed after {MAX_RETRIES} retries: {url}")

# -------------------------
# Group Info / Members
# -------------------------
async def get_group_info(session, group_id):
    url = f"{BASE_GROUPS_URL}/v1/groups/{group_id}"
    return await fetch_json(session, url)

async def get_all_group_members(session, group_id):
    members = {}
    cursor = None

    while True:
        params = {"limit": 100}
        if cursor:
            params["cursor"] = cursor

        data = await fetch_json(session, f"{BASE_GROUPS_URL}/v1/groups/{group_id}/users", params)

        if not data or "data" not in data:
            return None  # permission denied / invalid

        for entry in data.get("data", []):
            user = entry["user"]
            members[user["userId"]] = user["username"]

        cursor = data.get("nextPageCursor")
        if not cursor:
            break

    return members

# -------------------------
# Fetch Blacklisted Groups
# -------------------------
async def fetch_blacklisted_groups(session, group_ids):
    semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
    user_groups = defaultdict(set)
    skipped_groups = []

    async def worker(gid):
        async with semaphore:
            try:
                print(Fore.YELLOW + f"\n\n[DEBUG] Fetching members for group {gid} with authenticated session...\n")
                members = await get_all_group_members(session, gid)
                if not members:
                    print(Fore.RED + f"[!] Could not access members for group {gid}. Skipping.")
                    skipped_groups.append(gid)
                    return
                for uid in members:
                    user_groups[uid].add(gid)
            except Exception as e:
                print(Fore.RED + f"[!] Failed group {gid}: {e}")
                skipped_groups.append(gid)

    tasks = [worker(gid) for gid in group_ids]

    for f in tqdm(asyncio.as_completed(tasks),
                  total=len(tasks),
                  desc="Blacklisted groups"):
        await f

    return user_groups, skipped_groups

# -------------------------
# Discord Webhook
# -------------------------
async def send_webhook(session, file_path):
    webhook_url = os.getenv("DISCORD_WEBHOOK")
    if not webhook_url:
        return

    contents = Path(file_path).read_text()
    chunks = [
        contents[i:i + DISCORD_LIMIT]
        for i in range(0, len(contents), DISCORD_LIMIT)
    ]

    for chunk in chunks:
        payload = {"content": f"```json\n{chunk}\n```"}
        async with session.post(webhook_url, json=payload):
            pass

# -------------------------
# Main Async
# -------------------------
async def main_async(args):

    clearTerminal()

    # Get and sanitize Roblox cookie
    roblox_cookie = os.getenv("ROBLOX_COOKIE", "").strip()
    if not roblox_cookie:
        print(Fore.RED + "[!] No ROBLOX_COOKIE detected. Script will attempt public fetch only.\n")
        session_headers = {"User-Agent": USER_AGENT}
    else:
        print(Fore.GREEN + "[✓] Auth cookie detected. \n")
        session_headers = {"User-Agent": USER_AGENT, "Cookie": f".ROBLOSECURITY={roblox_cookie}"}

    # Use a single session for everything
    async with aiohttp.ClientSession(headers=session_headers) as session:

        # ----------------- Home Group -----------------
        print(Fore.WHITE + "[+] Fetching home group info...")
        home_info = await get_group_info(session, args.homeGroup)

        print(Fore.WHITE + "[+] Fetching home group members...")
        home_members = await get_all_group_members(session, args.homeGroup)
        if not home_members:
            print(Fore.RED + f"[!] Could not fetch members for home group {args.homeGroup}. Check your ROBLOX_COOKIE and group permissions.")
            return

        # ----------------- Blacklisted Groups -----------------
        print(Fore.WHITE + "[+] Fetching blacklisted groups...\n")
        blacklisted_map, skipped_groups = await fetch_blacklisted_groups(session, args.blacklisted)

        # ----------------- Build Results -----------------
        results = [
            {
                "userId": uid,
                "username": username,
                "blacklistedGroups": sorted(blacklisted_map[uid]),
            }
            for uid, username in home_members.items()
            if uid in blacklisted_map
        ]

        output_data = {
            "matches": results,
            "skippedGroups": skipped_groups
        }

        with open(args.output, "w", encoding="utf-8") as f:
            json.dump(output_data, f, indent=2)

        # Send webhook if available
        await send_webhook(session, args.output)

        print(Fore.BLUE + "\n========================================================================")
        print(Fore.GREEN + f"\n[✓] Done. {len(results)} matches found. \n")
        print(Fore.YELLOW + f"[i] Matches found: \n\n{results}")
        print(Fore.BLUE + f"\n[i] Skipped groups: {skipped_groups}")

# -------------------------
# CLI
# -------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--homeGroup",
        type=int,
        default=int(os.getenv("HOME_GROUP", DEFAULT_HOME_GROUP)),
        help="Home group ID",
    )
    parser.add_argument(
        "--blacklisted",
        type=int,
        nargs="+",
        required=True,
        help="Blacklisted group IDs",
    )
    parser.add_argument("--output", default="results.json")

    args = parser.parse_args()
    asyncio.run(main_async(args))

if __name__ == "__main__":
    main()
