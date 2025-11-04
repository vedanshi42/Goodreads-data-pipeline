import logging

logger = logging.getLogger('goodreads')
logger.setLevel(logging.INFO)


def get_logger():
    return logger
