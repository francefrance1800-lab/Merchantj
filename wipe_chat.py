import asyncio
import os

from telethon import TelegramClient
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession

CHAT_ID = -1003376621047


async def main():
    # جلسة مؤقتة بالبوت، ما تمسش USER_SESSION
    client = TelegramClient(
        StringSession(), int(os.environ["API_ID"]), os.environ["API_HASH"]
    )
    await client.start(bot_token=os.environ["BOT_TOKEN"])

    chat = await client.get_entity(CHAT_ID)
    print("القروب/القناة:", chat.title)

    if input("باش تمسح كل الرسائل اكتب DELETE: ").strip() != "DELETE":
        print("ما تمسح والو.")
        await client.disconnect()
        return

    # رسالة مؤقتة باش نعرفو رقم آخر رسالة
    last = (await client.send_message(chat, "🧹", silent=True)).id
    start = last

    while start > 0:
        ids = list(range(max(1, start - 99), start + 1))

        try:
            await client.delete_messages(chat, ids)
        except FloodWaitError as e:
            print("نستناو", e.seconds, "ثانية")
            await asyncio.sleep(e.seconds + 1)
            continue

        start -= 100
        print(f"باقي {max(start, 0)}")
        await asyncio.sleep(1)

    print("كمل ✅")
    await client.disconnect()


asyncio.run(main())
