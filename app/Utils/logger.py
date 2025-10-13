"""
Sistema de logging avanzado para el pipeline ETL
"""
import logging
import logging.handlers
from pathlib import Path
from datetime import datetime
from typing import Optional, Dict, Any
import functools
import time
from colorlog import ColoredFormatter


class ETLLogger:
    """Sistema de logging avanzado con múltiples handlers"""
    
    def __init__(self, name: str = "ETL_Pipeline", log_dir: Optional[Path] = None):
        """
        Inicializa el logger
        
        Args:
            name: Nombre del logger
            log_dir: Directorio para los logs
        """
        self.name = name
        self.log_dir = log_dir or Path("logs")
        self.log_dir.mkdir(parents=True, exist_ok=True)
        
        self.logger = logging.getLogger(name)
        self.logger.setLevel(logging.DEBUG)
        self.logger.handlers = []  # Limpiar handlers existentes
        
        self._setup_handlers()
    
    def _setup_handlers(self):
        """Configura los handlers de logging"""
        
        # 1. Console Handler con colores
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_formatter = ColoredFormatter(
            "%(log_color)s%(asctime)s - %(name)s - %(levelname)s - %(message)s%(reset)s",
            datefmt="%Y-%m-%d %H:%M:%S",
            log_colors={
                'DEBUG': 'cyan',
                'INFO': 'green',
                'WARNING': 'yellow',
                'ERROR': 'red',
                'CRITICAL': 'bold_red',
            }
        )
        console_handler.setFormatter(console_formatter)
        self.logger.addHandler(console_handler)
        
        # 2. File Handler para todos los logs
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        file_handler = logging.FileHandler(
            self.log_dir / f"etl_pipeline_{timestamp}.log",
            encoding='utf-8'
        )
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        file_handler.setFormatter(file_formatter)
        self.logger.addHandler(file_handler)
        
        # 3. Rotating File Handler para logs de error
        error_handler = logging.handlers.RotatingFileHandler(
            self.log_dir / "errors.log",
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding='utf-8'
        )
        error_handler.setLevel(logging.ERROR)
        error_handler.setFormatter(file_formatter)
        self.logger.addHandler(error_handler)
        
        # 4. Performance log handler
        perf_handler = logging.FileHandler(
            self.log_dir / f"performance_{timestamp}.log",
            encoding='utf-8'
        )
        perf_handler.setLevel(logging.INFO)
        perf_handler.addFilter(PerformanceFilter())
        perf_handler.setFormatter(file_formatter)
        self.logger.addHandler(perf_handler)
    
    def get_logger(self) -> logging.Logger:
        """Retorna el logger configurado"""
        return self.logger
    
    def log_with_context(self, level: str, message: str, context: Optional[Dict[str, Any]] = None):
        """
        Log con contexto adicional
        
        Args:
            level: Nivel de log (DEBUG, INFO, WARNING, ERROR, CRITICAL)
            message: Mensaje a loggear
            context: Contexto adicional
        """
        if context:
            context_str = " | ".join([f"{k}={v}" for k, v in context.items()])
            message = f"{message} | Context: {context_str}"
        
        log_method = getattr(self.logger, level.lower())
        log_method(message)
    
    def log_performance(self, operation: str, duration: float, details: Optional[Dict[str, Any]] = None):
        """
        Log específico para métricas de performance
        
        Args:
            operation: Nombre de la operación
            duration: Duración en segundos
            details: Detalles adicionales
        """
        message = f"PERFORMANCE | Operation: {operation} | Duration: {duration:.2f}s"
        if details:
            details_str = " | ".join([f"{k}={v}" for k, v in details.items()])
            message = f"{message} | {details_str}"
        
        self.logger.info(message)


class PerformanceFilter(logging.Filter):
    """Filtro para logs de performance"""
    
    def filter(self, record):
        """Filtra solo mensajes de performance"""
        return "PERFORMANCE" in record.getMessage()


def log_execution_time(logger: Optional[logging.Logger] = None):
    """
    Decorador para loggear el tiempo de ejecución de funciones
    
    Args:
        logger: Logger a usar (opcional)
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            _logger = logger or logging.getLogger(__name__)
            start_time = time.time()
            
            _logger.debug(f"Starting {func.__name__}")
            
            try:
                result = func(*args, **kwargs)
                duration = time.time() - start_time
                _logger.info(f"PERFORMANCE | Function: {func.__name__} | Duration: {duration:.2f}s | Status: SUCCESS")
                return result
            except Exception as e:
                duration = time.time() - start_time
                _logger.error(f"PERFORMANCE | Function: {func.__name__} | Duration: {duration:.2f}s | Status: FAILED | Error: {str(e)}")
                raise
        
        return wrapper
    return decorator


def log_function_call(logger: Optional[logging.Logger] = None):
    """
    Decorador para loggear llamadas a funciones con sus argumentos
    
    Args:
        logger: Logger a usar (opcional)
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            _logger = logger or logging.getLogger(__name__)
            
            # Log argumentos
            args_str = ", ".join([repr(a) for a in args])
            kwargs_str = ", ".join([f"{k}={repr(v)}" for k, v in kwargs.items()])
            all_args = ", ".join(filter(None, [args_str, kwargs_str]))
            
            _logger.debug(f"Calling {func.__name__}({all_args})")
            
            result = func(*args, **kwargs)
            
            _logger.debug(f"Completed {func.__name__}")
            
            return result
        
        return wrapper
    return decorator


class LogContext:
    """Context manager para logging con contexto"""
    
    def __init__(self, logger: logging.Logger, operation: str, level: str = "INFO"):
        """
        Inicializa el contexto
        
        Args:
            logger: Logger a usar
            operation: Nombre de la operación
            level: Nivel de log
        """
        self.logger = logger
        self.operation = operation
        self.level = level
        self.start_time = None
    
    def __enter__(self):
        """Entrada al contexto"""
        self.start_time = time.time()
        log_method = getattr(self.logger, self.level.lower())
        log_method(f"Starting operation: {self.operation}")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Salida del contexto"""
        duration = time.time() - self.start_time
        
        if exc_type is None:
            self.logger.info(f"PERFORMANCE | Operation: {self.operation} | Duration: {duration:.2f}s | Status: SUCCESS")
        else:
            self.logger.error(f"PERFORMANCE | Operation: {self.operation} | Duration: {duration:.2f}s | Status: FAILED | Error: {exc_val}")
        
        return False  # No suprimir excepciones
