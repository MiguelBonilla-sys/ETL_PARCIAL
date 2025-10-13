"""
Configuración y gestión de sesiones Spark
"""
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
from typing import Optional, Dict, Any
import logging
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent.parent))
from app.config.config import SPARK_CONFIG

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SparkSessionManager:
    """Gestiona la creación y configuración de sesiones Spark"""
    
    _instance: Optional[SparkSession] = None
    
    @classmethod
    def get_session(cls, app_name: Optional[str] = None, 
                   config: Optional[Dict[str, Any]] = None) -> SparkSession:
        """
        Obtiene o crea una sesión de Spark con configuración optimizada
        
        Args:
            app_name: Nombre de la aplicación
            config: Configuración adicional
            
        Returns:
            SparkSession configurada
        """
        if cls._instance is None:
            cls._instance = cls._create_session(app_name, config)
        return cls._instance
    
    @classmethod
    def _create_session(cls, app_name: Optional[str] = None,
                       config: Optional[Dict[str, Any]] = None) -> SparkSession:
        """Crea una nueva sesión de Spark"""
        
        app_name = app_name or SPARK_CONFIG.get("app_name", "ETL_Pipeline")
        final_config = SPARK_CONFIG.copy()
        
        if config:
            final_config.update(config)
        
        # Crear configuración de Spark
        spark_conf = SparkConf()
        spark_conf.setAppName(app_name)
        
        # Aplicar configuraciones
        for key, value in final_config.items():
            if key != "app_name":
                spark_conf.set(key, str(value))
        
        # Crear sesión
        spark = SparkSession.builder.config(conf=spark_conf).getOrCreate()
        
        # Configurar nivel de log
        spark.sparkContext.setLogLevel("WARN")
        
        logger.info(f"✅ Spark session created: {app_name}")
        logger.info(f"   Spark version: {spark.version}")
        logger.info(f"   Master: {final_config.get('master', 'local')}")
        
        return spark
    
    @classmethod
    def stop_session(cls):
        """Detiene la sesión actual de Spark"""
        if cls._instance:
            cls._instance.stop()
            logger.info("🛑 Spark session stopped")
            cls._instance = None
    
    @classmethod
    def get_session_info(cls) -> Dict[str, Any]:
        """Obtiene información sobre la sesión actual"""
        if cls._instance:
            return {
                "app_name": cls._instance.sparkContext.appName,
                "app_id": cls._instance.sparkContext.applicationId,
                "version": cls._instance.version,
                "master": cls._instance.sparkContext.master,
                "default_parallelism": cls._instance.sparkContext.defaultParallelism
            }
        return {}


def optimize_spark_config(data_size_gb: float = 1.0) -> Dict[str, Any]:
    """
    Genera configuración optimizada basada en el tamaño de datos
    
    Args:
        data_size_gb: Tamaño estimado de datos en GB
        
    Returns:
        Configuración optimizada
    """
    config = SPARK_CONFIG.copy()
    
    if data_size_gb < 1:
        # Configuración para datasets pequeños
        config.update({
            "spark.sql.shuffle.partitions": "50",
            "spark.driver.memory": "2g",
            "spark.executor.memory": "2g"
        })
    elif data_size_gb < 10:
        # Configuración para datasets medianos
        config.update({
            "spark.sql.shuffle.partitions": "200",
            "spark.driver.memory": "4g",
            "spark.executor.memory": "4g"
        })
    else:
        # Configuración para datasets grandes
        config.update({
            "spark.sql.shuffle.partitions": "400",
            "spark.driver.memory": "8g",
            "spark.executor.memory": "8g",
            "spark.sql.adaptive.skewJoin.enabled": "true"
        })
    
    return config
