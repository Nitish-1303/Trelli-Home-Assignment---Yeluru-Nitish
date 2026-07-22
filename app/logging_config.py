import logging

# Basic logging config
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(filename)s:%(lineno)d: %(message)s",
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger("trellis")
