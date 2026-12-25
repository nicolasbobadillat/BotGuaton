import html
import os
import json
import logging
import requests

MAX_TELEGRAM_MESSAGE_LEN = 4096

try:
    from dotenv import load_dotenv
    load_dotenv()
    _repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    for cand in [
        os.path.join(_repo_root, ".env"),
        os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"),
        "/opt/airflow/botguaton_publish_ops/.env",
    ]:
        if os.path.exists(cand):
            load_dotenv(cand)
except Exception:
    pass

logger = logging.getLogger(__name__)


def send_alert(message: str, level: str = "ERROR", context: dict = None):
    """
    Send an alert notification via Telegram or Log.
    PF_ALERT_CHANNEL: telegram | log (default: telegram if creds exist else log)
    Reads credentials strictly from environment variables (.env).
    """
    token = (
        os.environ.get("PF_TELEGRAM_BOT_TOKEN")
        or os.environ.get("TELEGRAM_BOT_TOKEN")
        or None
    )
    chat_id = (
        os.environ.get("PF_TELEGRAM_CHAT_ID")
        or os.environ.get("TELEGRAM_CHAT_ID")
        or None
    )

    channel = os.environ.get("PF_ALERT_CHANNEL")
    if not channel:
        channel = "telegram" if (token and chat_id) else "log"
    channel = channel.lower()
    
    # Enrich message with context if provided
    use_html = "</b>" in message
    full_message = f"[{level}] {message}"
    if context:
        ctx_str = json.dumps(context, indent=2, ensure_ascii=False)
        if use_html:
            ctx_str = f"<pre>{html.escape(ctx_str)}</pre>"
        full_message += f"\nContext: {ctx_str}"

    if len(full_message) > MAX_TELEGRAM_MESSAGE_LEN:
        suffix = "\n...[truncated]"
        if use_html and "<pre>" in full_message:
            suffix = "\n...[truncated]</pre>"
        full_message = full_message[: MAX_TELEGRAM_MESSAGE_LEN - len(suffix)] + suffix

    if channel == "telegram":
        if token and chat_id:
            try:
                url = f"https://api.telegram.org/bot{token}/sendMessage"
                payload = {
                    "chat_id": chat_id,
                    "text": full_message,
                }
                if use_html:
                    payload["parse_mode"] = "HTML"
                response = requests.post(url, json=payload, timeout=10)
                response.raise_for_status()
                logger.info("Telegram alert sent successfully.")
                return True
            except Exception as e:
                logger.error(f"Failed to send Telegram alert: {e}")
                # Fallback to log
        else:
            logger.warning("Telegram credentials missing (PF_TELEGRAM_BOT_TOKEN/PF_TELEGRAM_CHAT_ID).")

    # Fallback to Log
    if level == "ERROR":
        logger.error(full_message)
    elif level == "WARNING":
        logger.warning(full_message)
    else:
        logger.info(full_message)
    
    return True
