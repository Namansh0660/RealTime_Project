from src.utils.config_loader import CONFIG
from loguru import logger

def main():
    logger.info("✅ Environment Setup Verification Started")

    try:
        for key, val in CONFIG.items():
            logger.info(f"{key}: {val}")
        logger.success("All environment variables loaded successfully ✅")

    except Exception as e:
        logger.error(f"Error during environment verification: {e}")
        exit(1)

    logger.info("Phase 1 environment setup complete! Ready for Phase 2 🚀")

if __name__ == "__main__":
    main()
