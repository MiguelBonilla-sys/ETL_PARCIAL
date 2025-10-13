"""
Módulo de carga de datos en múltiples formatos
"""
from pyspark.sql import DataFrame
from typing import Optional, Dict, Any
import logging
import sqlite3
import pandas as pd
from pathlib import Path
import sys
import json

sys.path.append(str(Path(__file__).parent.parent.parent))
from app.config.config import PROCESSED_DATA_DIR, OUTPUTS_DIR, OUTPUT_CONFIG

logger = logging.getLogger(__name__)


class DataLoader:
    """Carga datos procesados en múltiples formatos"""
    
    def __init__(self, df: DataFrame):
        """
        Inicializa el cargador
        
        Args:
            df: DataFrame a cargar
        """
        self.df = df
        self.loaded_files = []
    
    def save_to_parquet(self, output_path: Optional[str] = None,
                       compression: Optional[str] = None) -> str:
        """
        Guarda DataFrame en formato Parquet
        
        Args:
            output_path: Ruta de salida
            compression: Tipo de compresión
            
        Returns:
            Ruta del archivo guardado
        """
        logger.info("💾 Saving to Parquet format...")
        
        if output_path is None:
            output_path = str(PROCESSED_DATA_DIR / "sentiment_analysis.parquet")
        
        compression = compression or OUTPUT_CONFIG["parquet_compression"]
        
        try:
            self.df.write \
                .mode("overwrite") \
                .option("compression", compression) \
                .parquet(output_path)
            
            logger.info(f"✅ Parquet saved: {output_path}")
            logger.info(f"   Compression: {compression}")
            
            self.loaded_files.append(output_path)
            return output_path
            
        except Exception as e:
            logger.error(f"❌ Error saving Parquet: {str(e)}")
            raise
    
    def save_to_csv(self, output_path: Optional[str] = None,
                   single_file: bool = True) -> str:
        """
        Guarda DataFrame en formato CSV
        
        Args:
            output_path: Ruta de salida
            single_file: Si generar un solo archivo
            
        Returns:
            Ruta del archivo guardado
        """
        logger.info("📄 Saving to CSV format...")
        
        if output_path is None:
            output_path = str(PROCESSED_DATA_DIR / "sentiment_analysis.csv")
        
        try:
            if single_file:
                # Coalesce para un solo archivo
                self.df.coalesce(1).write \
                    .mode("overwrite") \
                    .option("header", "true") \
                    .option("encoding", "utf-8") \
                    .csv(output_path)
            else:
                self.df.write \
                    .mode("overwrite") \
                    .option("header", "true") \
                    .option("encoding", "utf-8") \
                    .csv(output_path)
            
            logger.info(f"✅ CSV saved: {output_path}")
            
            self.loaded_files.append(output_path)
            return output_path
            
        except Exception as e:
            logger.error(f"❌ Error saving CSV: {str(e)}")
            raise
    
    def save_to_sqlite(self, db_path: Optional[str] = None,
                      table_name: Optional[str] = None) -> str:
        """
        Guarda DataFrame en base de datos SQLite
        
        Args:
            db_path: Ruta de la base de datos
            table_name: Nombre de la tabla
            
        Returns:
            Ruta de la base de datos
        """
        logger.info("🗄️ Saving to SQLite database...")
        
        if db_path is None:
            db_path = str(OUTPUTS_DIR / OUTPUT_CONFIG["sqlite_db"])
        
        if table_name is None:
            table_name = OUTPUT_CONFIG["table_name"]
        
        try:
            # Convertir a Pandas para SQLite
            pandas_df = self.df.toPandas()
            
            # Crear directorio si no existe
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
            
            # Conectar y guardar
            conn = sqlite3.connect(db_path)
            pandas_df.to_sql(table_name, conn, if_exists='replace', index=False)
            
            # Crear índices para optimizar consultas
            cursor = conn.cursor()
            cursor.execute(f"CREATE INDEX IF NOT EXISTS idx_date ON {table_name}(Date)")
            cursor.execute(f"CREATE INDEX IF NOT EXISTS idx_label ON {table_name}(Label)")
            cursor.execute(f"CREATE INDEX IF NOT EXISTS idx_sentiment ON {table_name}(sentiment)")
            
            conn.commit()
            conn.close()
            
            logger.info(f"✅ SQLite saved: {db_path}")
            logger.info(f"   Table: {table_name}")
            logger.info(f"   Rows: {len(pandas_df):,}")
            
            self.loaded_files.append(db_path)
            return db_path
            
        except Exception as e:
            logger.error(f"❌ Error saving SQLite: {str(e)}")
            raise
    
    def save_to_json(self, output_path: Optional[str] = None) -> str:
        """
        Guarda DataFrame en formato JSON
        
        Args:
            output_path: Ruta de salida
            
        Returns:
            Ruta del archivo guardado
        """
        logger.info("📋 Saving to JSON format...")
        
        if output_path is None:
            output_path = str(OUTPUTS_DIR / "sentiment_analysis.json")
        
        try:
            self.df.write \
                .mode("overwrite") \
                .option("encoding", "utf-8") \
                .json(output_path)
            
            logger.info(f"✅ JSON saved: {output_path}")
            
            self.loaded_files.append(output_path)
            return output_path
            
        except Exception as e:
            logger.error(f"❌ Error saving JSON: {str(e)}")
            raise
    
    def create_summary_report(self, output_path: Optional[str] = None) -> Dict[str, Any]:
        """
        Crea un reporte resumen del proceso ETL
        
        Args:
            output_path: Ruta para guardar el reporte
            
        Returns:
            Diccionario con el resumen
        """
        logger.info("📊 Creating summary report...")
        
        # Calcular estadísticas
        total_rows = self.df.count()
        total_cols = len(self.df.columns)
        
        # Distribución de sentimiento
        sentiment_dist = self.df.groupBy("sentiment").count().collect()
        sentiment_dict = {row["sentiment"]: row["count"] for row in sentiment_dist}
        
        # Estadísticas de texto
        text_stats = self.df.select(
            mean("word_count").alias("avg_words"),
            mean("news_count").alias("avg_news"),
            mean("avg_news_length").alias("avg_length"),
            min("Date").alias("min_date"),
            max("Date").alias("max_date")
        ).collect()[0]
        
        report = {
            "etl_summary": {
                "total_rows": total_rows,
                "total_columns": total_cols,
                "date_range": f"{text_stats['min_date']} to {text_stats['max_date']}"
            },
            "sentiment_distribution": sentiment_dict,
            "text_statistics": {
                "avg_word_count": float(text_stats["avg_words"]) if text_stats["avg_words"] else 0,
                "avg_news_count": float(text_stats["avg_news"]) if text_stats["avg_news"] else 0,
                "avg_news_length": float(text_stats["avg_length"]) if text_stats["avg_length"] else 0
            },
            "output_files": self.loaded_files
        }
        
        # Guardar reporte si se especifica ruta
        if output_path:
            output_path = Path(output_path)
        else:
            output_path = OUTPUTS_DIR / "etl_summary_report.json"
        
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=2, default=str)
        
        logger.info(f"✅ Report saved: {output_path}")
        
        return report
    
    def save_all_formats(self) -> Dict[str, str]:
        """
        Guarda en todos los formatos disponibles
        
        Returns:
            Diccionario con las rutas de los archivos
        """
        logger.info("💾 Saving data in all formats...")
        
        paths = {}
        
        try:
            paths["parquet"] = self.save_to_parquet()
            paths["csv"] = self.save_to_csv()
            paths["sqlite"] = self.save_to_sqlite()
            paths["json"] = self.save_to_json()
            paths["report"] = str(OUTPUTS_DIR / "etl_summary_report.json")
            
            self.create_summary_report(paths["report"])
            
            logger.info("✅ All formats saved successfully")
            
        except Exception as e:
            logger.error(f"❌ Error saving formats: {str(e)}")
            raise
        
        return paths
