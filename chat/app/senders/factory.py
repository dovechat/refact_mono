from app.senders.telegram_bot import TelegramBotSender
from app.senders.telegram_user import TelegramUserSender
from app.senders.vk import VKSender
from app.senders.waba import WabaSender
from app.senders.whatsapp_green import WhatsAppGreenSender
from services.storage_service import StorageService


class SenderFactory:
    @staticmethod
    def get_sender(channel_type: str, storage: StorageService):
        if channel_type == "telegram_user":
            return TelegramUserSender()
        elif channel_type == "telegram_bot":
            return TelegramBotSender()
        elif channel_type == "whatsapp_green":
            return WhatsAppGreenSender(storage)
        elif channel_type == "waba":
            return WabaSender()
        elif channel_type == "vk":
            return VKSender(storage)
        else:
            raise ValueError(f"Unknown channel type: {channel_type}")