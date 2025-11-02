import logging
import sys
import os
from logging.handlers import TimedRotatingFileHandler

from config import BASE_DIR 

def setup_logging():
    """Настраивает конфигурацию логирования с автоматической ротацией."""
    logger = logging.getLogger()
    # Установим уровень DEBUG, чтобы видеть подробные логи от стратегии
    logger.setLevel(logging.DEBUG)

    formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - [%(module)s:%(lineno)d] - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    # Для консоли оставим INFO, чтобы не было слишком много сообщений
    stream_handler.setLevel(logging.INFO)
    
    log_filename = 'trap_bot.log'
    log_file_path = os.path.join(BASE_DIR, log_filename)
    
    # В файл будем писать все, начиная с DEBUG
    file_handler = TimedRotatingFileHandler(
        log_file_path,
        when='midnight',
        interval=1,
        backupCount=2,
        encoding='utf-8'
    )
    
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.DEBUG)

    if not logger.handlers:
        logger.addHandler(stream_handler)
        logger.addHandler(file_handler)
    
    return logger

logger = setup_logging()
