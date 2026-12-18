import os
import requests
from app_logger import get_logger

logger = get_logger(__name__)


def send_to_telegram(message, image="pump.jpg", chat_id="-1003830730280"):
    """Send a Telegram alert via Bot API if CENTAURUS_TELEGRAM_BOT_TOKEN is set.

    Fails gracefully when unconfigured or when the site has no internet.
    """
    bot_token = os.environ.get("CENTAURUS_TELEGRAM_BOT_TOKEN", "").strip()
    if not bot_token:
        logger.warning("Telegram bot token not configured (CENTAURUS_TELEGRAM_BOT_TOKEN); skipping alert: %s", str(message)[:80])
        return False

    try:
        if image and os.path.isfile(image):
            url = f"https://api.telegram.org/bot{bot_token}/sendPhoto"
            with open(image, "rb") as img_file:
                resp = requests.post(
                    url,
                    data={"chat_id": chat_id, "caption": message},
                    files={"photo": img_file},
                    timeout=10,
                )
        else:
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            resp = requests.post(
                url,
                json={"chat_id": chat_id, "text": message},
                timeout=10,
            )
        resp.raise_for_status()
        logger.info("Telegram alert sent successfully (chat_id=%s)", chat_id)
        return True
    except requests.RequestException as e:
        logger.warning("Telegram alert failed (offline or API error): %s", e)
        return False
    except Exception as e:
        logger.error("Unexpected error in send_to_telegram: %s", e, exc_info=True)
        return False
