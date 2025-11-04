import os
from dotenv import load_dotenv
from loguru import logger

# Load environment variables
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), "../../config/.env"))

def get_env_var(var_name, default=None):
    value = os.getenv(var_name, default)
    if value is None:
        logger.warning(f"Environment variable '{var_name}' not set. Using default: {default}")
    return value

# Global Configuration
CONFIG = {
    "YOUTUBE_API_KEY": get_env_var("YOUTUBE_API_KEY"),
    "KAFKA_BROKER": get_env_var("KAFKA_BROKER"),
    "CHAT_RAW_TOPIC": get_env_var("CHAT_RAW_TOPIC"),
    "CHAT_ENRICHED_TOPIC": get_env_var("CHAT_ENRICHED_TOPIC"),
    "MONGO_URI": get_env_var("MONGO_URI"),
    "MONGO_DB": get_env_var("MONGO_DB"),
    "MONGO_COLLECTION": get_env_var("MONGO_COLLECTION"),
    "REDIS_HOST": get_env_var("REDIS_HOST"),
    "REDIS_PORT": int(get_env_var("REDIS_PORT", 6379))
}

logger.add("logs/system.log", rotation="1 MB", retention="5 days", level="INFO")
