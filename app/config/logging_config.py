"""
Configuración de logging para el pipeline ETL
"""
import logging
import logging.handlers
from pathlib import Path
from app.config.config import LOG_CONFIG, LOGS_DIR


def setup_logging():
    """
    Configura el sistema de logging para el pipeline ETL.
    
    Returns:
        logging.Logger: Logger configurado
    """
    # Crear el directorio de logs si no existe
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    
    # Configurar el logger principal
    logger = logging.getLogger()
    logger.setLevel(getattr(logging, LOG_CONFIG["level"]))
    
    # Limpiar handlers existentes
    logger.handlers.clear()
    
    # Formato de los logs
    formatter = logging.Formatter(
        LOG_CONFIG["format"],
        datefmt=LOG_CONFIG["date_format"]
    )
    
    # Handler para consola
    if LOG_CONFIG.get("console_output", True):
        console_handler = logging.StreamHandler()
        console_handler.setLevel(getattr(logging, LOG_CONFIG["level"]))
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
    
    # Handler para archivo
    if LOG_CONFIG.get("file_output", True):
        file_handler = logging.handlers.RotatingFileHandler(
            LOG_CONFIG["log_file"],
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        )
        file_handler.setLevel(getattr(logging, LOG_CONFIG["level"]))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    return logger


def get_logger(name: str) -> logging.Logger:
    """
    Obtiene un logger específico para un módulo.
    
    Args:
        name: Nombre del módulo
        
    Returns:
        logging.Logger: Logger configurado
    """
    return logging.getLogger(name)


def log_pipeline_start():
    """
    Registra el inicio del pipeline.
    """
    logger = get_logger(__name__)
    logger.info("🚀 Starting Dow Jones Sentiment Analysis ETL Pipeline")
    logger.info("=" * 60)


def log_pipeline_end(duration: float, status: str = "SUCCESS"):
    """
    Registra el final del pipeline.
    
    Args:
        duration: Duración del pipeline en segundos
        status: Estado final del pipeline
    """
    logger = get_logger(__name__)
    logger.info("=" * 60)
    logger.info(f"Pipeline completed with status: {status}")
    logger.info(f"Total duration: {duration:.2f} seconds")
    logger.info(f"Log file saved to: {LOG_CONFIG['log_file']}")
    logger.info("=" * 60)
