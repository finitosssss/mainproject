import asyncio

from volume_tracker import run_volume_tracker
from funding_monitor import run_funding_monitor
from telegram_tracker import run_telegram_tracker
from earn_tracker import run_earn_tracker
from support_bot import run_support_bot
from launchx_okx_bot import run_launchx_okx

async def main():
    await asyncio.gather(
        run_volume_tracker(),
        run_funding_monitor(),
        run_telegram_tracker(),
        run_earn_tracker(),
        run_support_bot(),
        run_launchx_okx()
    )

if __name__ == "__main__":
    asyncio.run(main())