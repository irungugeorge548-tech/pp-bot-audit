"""keep_qx_open.py - opens the Quotex relay, holds it, and TRACES
order frames. Place a manual trade in the window while this runs -
the platform's own orders/open payload prints to the terminal.
Ctrl+C when done."""
import asyncio
import time

from qx_client import QXClient, wait_for_demo


async def main():
    client = QXClient(debug_frames=True)
    await client.connect()
    if not await wait_for_demo(client, minutes=3):
        print("Not in DEMO - switch it in the window.")
        return
    client._debug_until = time.time() + 900   # trace the whole session
    try:
        bal = await client.get_balance(timeout=30.0)
    except Exception:
        bal = client._balance
    print(f"Terminal open | DEMO | balance ${bal:.2f}")
    print(">>> Click Buy or Sell MANUALLY in the window now - the "
          "platform's own order frame will print here. <<<")
    print("Ctrl+C here when finished.")
    try:
        while True:
            await asyncio.sleep(5)
    except KeyboardInterrupt:
        pass
    await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
