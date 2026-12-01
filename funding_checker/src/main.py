import asyncio

from volume_tracker import run_volume_tracker
from hedge_strategy import run_hedge_strategy
from unique_strategy import run_unique_strategy
from funding_monitor import run_funding_monitor
from telegram_tracker import run_telegram_tracker

async def main():
    await asyncio.gather(
        #run_hedge_strategy(),
        run_volume_tracker(),
        #run_unique_strategy(),
        #run_funding_monitor()
        run_telegram_tracker()
    )

if __name__ == "__main__":
    asyncio.run(main())