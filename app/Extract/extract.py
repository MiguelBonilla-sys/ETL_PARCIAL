"""
Módulo de extracción de datos con validación de schema
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import *
from typing import Optional, Dict, Any, List
import logging
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent.parent))
from app.config.config import DATA_CONFIG, RAW_DATA_DIR
from app.config.spark_config import SparkSessionManager

logger = logging.getLogger(__name__)


class DataExtractor:
    """Extrae y valida datos desde diferentes fuentes"""
    
    def __init__(self, spark: Optional[SparkSession] = None):
        """
        Inicializa el extractor
        
        Args:
            spark: Sesión de Spark opcional
        """
        self.spark = spark or SparkSessionManager.get_session()
        self.schema = self._define_schema()
        self.extracted_data: Optional[DataFrame] = None
    
    def _define_schema(self) -> StructType:
        """Define el schema esperado del dataset"""
        fields = [
            StructField("Date", StringType(), True),
            StructField("Label", IntegerType(), True)
        ]
        
        # Agregar columnas de noticias
        for i in range(1, 26):
            fields.append(StructField(f"Top{i}", StringType(), True))
        
        return StructType(fields)
    
    def extract_csv(self, file_path: Optional[str] = None,
                   validate_schema: bool = True) -> DataFrame:
        """
        Extrae datos desde un archivo CSV
        
        Args:
            file_path: Ruta al archivo CSV
            validate_schema: Si validar el schema
            
        Returns:
            DataFrame con los datos extraídos
        """
        if file_path is None:
            file_path = str(RAW_DATA_DIR / DATA_CONFIG["input_file"])
        
        logger.info(f"📂 Extracting data from: {file_path}")
        
        try:
            # Opciones de lectura
            read_options = {
                "header": "true",
                "inferSchema": "false" if validate_schema else "true",
                "encoding": DATA_CONFIG.get("encoding", "utf-8"),
                "nullValue": "NA",
                "dateFormat": DATA_CONFIG.get("date_format")
            }
            
            # Leer CSV
            if validate_schema:
                df = self.spark.read.schema(self.schema).options(**read_options).csv(file_path)
            else:
                df = self.spark.read.options(**read_options).csv(file_path)
            
            # Guardar referencia
            self.extracted_data = df
            
            # Información básica
            row_count = df.count()
            col_count = len(df.columns)
            
            logger.info(f"✅ Data extracted successfully")
            logger.info(f"   Rows: {row_count:,}")
            logger.info(f"   Columns: {col_count}")
            
            # Validar datos
            if validate_schema:
                self._validate_data(df)
            
            return df
            
        except Exception as e:
            logger.error(f"❌ Error extracting data: {str(e)}")
            raise
    
    def _validate_data(self, df: DataFrame):
        """
        Valida la calidad de los datos extraídos
        
        Args:
            df: DataFrame a validar
        """
        logger.info("🔍 Validating extracted data...")
        
        # Verificar columnas requeridas
        required_cols = ["Date", "Label"] + [f"Top{i}" for i in range(1, 26)]
        missing_cols = set(required_cols) - set(df.columns)
        
        if missing_cols:
            logger.warning(f"⚠️ Missing columns: {missing_cols}")
        
        # Verificar tipos de datos
        for field in df.schema.fields:
            logger.debug(f"   {field.name}: {field.dataType}")
        
        # Contar nulos por columna
        null_counts = {}
        for col in df.columns:
            null_count = df.filter(df[col].isNull()).count()
            if null_count > 0:
                null_counts[col] = null_count
        
        if null_counts:
            logger.info("📊 Null values found:")
            total_rows = df.count()
            for col, count in null_counts.items():
                percentage = (count / total_rows) * 100
                logger.info(f"   {col}: {count:,} ({percentage:.2f}%)")
    
    def get_sample(self, n: int = 5) -> List[Dict]:
        """
        Obtiene una muestra de los datos
        
        Args:
            n: Número de filas a retornar
            
        Returns:
            Lista de diccionarios con los datos
        """
        if self.extracted_data:
            return [row.asDict() for row in self.extracted_data.limit(n).collect()]
        return []
    
    def get_statistics(self) -> Dict[str, Any]:
        """
        Calcula estadísticas de los datos extraídos
        
        Returns:
            Diccionario con estadísticas
        """
        if not self.extracted_data:
            return {}
        
        df = self.extracted_data
        
        stats = {
            "total_rows": df.count(),
            "total_columns": len(df.columns),
            "columns": df.columns,
            "dtypes": df.dtypes,
            "null_analysis": {}
        }
        
        # Análisis de nulos
        for col in DATA_CONFIG["null_columns"]:
            if col in df.columns:
                null_count = df.filter(df[col].isNull() | (df[col] == "")).count()
                stats["null_analysis"][col] = {
                    "null_count": null_count,
                    "null_percentage": (null_count / stats["total_rows"]) * 100
                }
        
        # Distribución de etiquetas
        label_dist = df.groupBy("Label").count().collect()
        stats["label_distribution"] = {row["Label"]: row["count"] for row in label_dist}
        
        return stats
