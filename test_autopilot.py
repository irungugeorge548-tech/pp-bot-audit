"""test_autopilot.py - exercises the PO auto-pilot alone (no trading).
Opens the browser, lets the auto-pilot do its full job, reports PASS/FAIL.
    python test_autopilot.py
"""
import asyncio
import sys

from po_client import POClient, POAuthError


async def main():
    client = POClient("")
    print("Launching browser - HANDS OFF. Watching the auto-pilot...")
    try:
        await client.connect()
    except POAuthError as e:
        print(f"FAIL - could not even load the page: {e}")
        sys.exit(1)

    print(f"RESULT: demo={client.is_demo} "
          f"balance=${client._balance:.2f}")
    if client.is_demo and client._balance > 0:
        print("AUTOPILOT TEST PASS - reached DEMO hands-free")
        await client.disconnect()
        sys.exit(0)
    print("AUTOPILOT TEST FAIL - not in demo (read the auto-pilot "
          "lines above to see where it stopped)")
    print("The browser stays open for you to inspect.")
    sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
