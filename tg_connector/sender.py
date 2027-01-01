import logging
import sys
from io import BytesIO

from telethon.errors import ImageProcessFailedError

from infra.utils import get_file_from_s3

logging.basicConfig(level=logging.DEBUG, format="%(levelname)s: %(message)s", stream=sys.stdout)
log = logging.getLogger("uvicorn")


async def send_message(client, entity, text, media):
    """Возвращает (отправленные сообщения, имена повреждённых файлов)."""
    log.info(f"\n\n send_telegram_message entity {entity} text {text} media {media} \n\n ")

    if not media:
        return [await client.send_message(entity, text or "")], []

    files = []
    for item in media:
        content, filename = await get_file_from_s3(item["id"])
        file = BytesIO(content)
        file.name = item.get("file_name", filename)
        file.mime_type = item.get("mime_type")
        files.append(file)

    try:
        sent = await client.send_file(entity, files, caption=text or "")
        return (sent if isinstance(sent, list) else [sent]), []
    except ImageProcessFailedError:
        log.warning("ERROR: альбом отклонён Telegram, отправляем файлы по одному")

    sent, failed = [], []
    for file in files:
        file.seek(0)
        try:
            caption = "" if sent else (text or "")
            sent.append(await client.send_file(entity, file, caption=caption))
        except ImageProcessFailedError:
            failed.append(file.name)

    if not sent and text:
        sent.append(await client.send_message(entity, text))

    return sent, failed


def broken_files_text(names: list[str]) -> str:
    return f"Файл {', '.join(names)} повреждён и не отправлен"
