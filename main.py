"""
ETL Pipeline Principal - Análisis de Sentimiento Dow Jones
=========================================================
Orquesta todo el proceso ETL con manejo de errores y logging
"""
import sys
import time
import traceback
from pathlib import Path
from datetime import datetime
from typing import Dict, Any, Optional
import logging
from colorlog import ColoredFormatter

# Configurar path
sys.path.append(str(Path(__file__).parent))

from app.config.spark_config import SparkSessionManager, optimize_spark_config
from app.Extract.extract import DataExtractor
from app.Transform.transform import DataTransformer
from app.Transform.feature_eng import FeatureEngineer
from app.Load.loader import DataLoader
from app.Visualize.visualizer import SentimentVisualizer
from app.config.config import LOG_CONFIG, RAW_DATA_DIR, DATA_CONFIG


class ETLOrchestrator:
    """Orquesta el pipeline ETL completo"""
    
    def __init__(self):
        """Inicializa el orquestador"""
        self.start_time = time.time()
        self.spark = None
        self.logger = self._setup_logging()
        self.metrics = {
            "start_time": datetime.now().isoformat(),
            "steps_completed": [],
            "errors": [],
            "warnings": []
        }
    
    def _setup_logging(self) -> logging.Logger:
        """Configura el sistema de logging con colores"""
        logger = logging.getLogger("ETL_Pipeline")
        logger.setLevel(LOG_CONFIG["level"])
        
        # Handler para consola con colores
        console_handler = logging.StreamHandler()
        console_handler.setLevel(LOG_CONFIG["level"])
        
        # Formato con colores
        color_formatter = ColoredFormatter(
            "%(log_color)s%(asctime)s - %(name)s - %(levelname)s - %(message)s%(reset)s",
            datefmt=LOG_CONFIG["date_format"],
            log_colors={
                'DEBUG': 'cyan',
                'INFO': 'green',
                'WARNING': 'yellow',
                'ERROR': 'red',
                'CRITICAL': 'bold_red',
            }
        )
        
        console_handler.setFormatter(color_formatter)
        logger.addHandler(console_handler)
        
        # Handler para archivo
        file_handler = logging.FileHandler(LOG_CONFIG["log_file"])
        file_handler.setLevel(LOG_CONFIG["level"])
        file_formatter = logging.Formatter(LOG_CONFIG["format"], LOG_CONFIG["date_format"])
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)
        
        return logger
    
    def print_banner(self):
        """Imprime el banner del ETL"""
        banner = """
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║     📊 DOW JONES SENTIMENT ANALYSIS ETL PIPELINE 📊          ║
║                                                              ║
║     Version: 1.0.0                                           ║
║     Dataset: Kaggle Sentiment Analysis                      ║
║     Tech Stack: PySpark + Python                            ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
        """
        print(banner)
        self.logger.info("Starting ETL Pipeline")
    
    def extract_phase(self) -> Any:
        """Fase de extracción de datos"""
        self.logger.info("=" * 60)
        self.logger.info("📥 PHASE 1: DATA EXTRACTION")
        self.logger.info("=" * 60)
        
        try:
            # Inicializar Spark
            self.spark = SparkSessionManager.get_session()
            
            # Extraer datos
            extractor = DataExtractor(self.spark)
            file_path = str(RAW_DATA_DIR / DATA_CONFIG["input_file"])
            
            df = extractor.extract_csv(file_path, validate_schema=True)
            
            # Obtener estadísticas
            stats = extractor.get_statistics()
            
            self.logger.info(f"✅ Extraction completed")
            self.logger.info(f"   Total rows: {stats['total_rows']:,}")
            self.logger.info(f"   Total columns: {stats['total_columns']}")
            self.logger.info(f"   Label distribution: {stats['label_distribution']}")
            
            self.metrics["steps_completed"].append("extraction")
            self.metrics["extraction_stats"] = stats
            
            return df
            
        except Exception as e:
            self.logger.error(f"❌ Extraction failed: {str(e)}")
            self.metrics["errors"].append(f"Extraction: {str(e)}")
            raise
    
    def transform_phase(self, df: Any) -> Any:
        """Fase de transformación de datos"""
        self.logger.info("=" * 60)
        self.logger.info("🔧 PHASE 2: DATA TRANSFORMATION")
        self.logger.info("=" * 60)
        
        try:
            # Transformación básica
            transformer = DataTransformer(df)
            df_transformed = transformer.transform()
            
            # Feature engineering
            self.logger.info("🎯 Applying feature engineering...")
            feature_eng = FeatureEngineer(df_transformed)
            df_transformed = feature_eng.create_time_features()
            df_transformed = feature_eng.create_sentiment_indicators()
            
            # Obtener resumen
            summary = transformer.get_summary()
            
            self.logger.info(f"✅ Transformation completed")
            self.logger.info(f"   Original rows: {summary['original_rows']:,}")
            self.logger.info(f"   Final rows: {summary['final_rows']:,}")
            self.logger.info(f"   Columns added: {summary['columns_added']}")
            
            self.metrics["steps_completed"].append("transformation")
            self.metrics["transformation_summary"] = summary
            
            return df_transformed
            
        except Exception as e:
            self.logger.error(f"❌ Transformation failed: {str(e)}")
            self.metrics["errors"].append(f"Transformation: {str(e)}")
            raise
    
    def load_phase(self, df: Any) -> Dict[str, str]:
        """Fase de carga de datos"""
        self.logger.info("=" * 60)
        self.logger.info("💾 PHASE 3: DATA LOADING")
        self.logger.info("=" * 60)
        
        try:
            loader = DataLoader(df)
            
            # Guardar en todos los formatos
            paths = loader.save_all_formats()
            
            self.logger.info(f"✅ Loading completed")
            for format_type, path in paths.items():
                self.logger.info(f"   {format_type}: {path}")
            
            self.metrics["steps_completed"].append("loading")
            self.metrics["output_files"] = paths
            
            return paths
            
        except Exception as e:
            self.logger.error(f"❌ Loading failed: {str(e)}")
            self.metrics["errors"].append(f"Loading: {str(e)}")
            raise
    
    def visualization_phase(self) -> List[str]:
        """Fase de visualización"""
        self.logger.info("=" * 60)
        self.logger.info("📊 PHASE 4: DATA VISUALIZATION")
        self.logger.info("=" * 60)
        
        try:
            visualizer = SentimentVisualizer()
            charts = visualizer.generate_all_visualizations()
            
            self.logger.info(f"✅ Visualization completed")
            self.logger.info(f"   Charts generated: {len(charts)}")
            
            self.metrics["steps_completed"].append("visualization")
            self.metrics["charts"] = charts
            
            return charts
            
        except Exception as e:
            self.logger.error(f"❌ Visualization failed: {str(e)}")
            self.metrics["errors"].append(f"Visualization: {str(e)}")
            raise
    
    def print_summary(self):
        """Imprime el resumen del proceso"""
        elapsed_time = time.time() - self.start_time
        
        summary = f"""
╔══════════════════════════════════════════════════════════════╗
║                    PIPELINE SUMMARY                          ║
╠══════════════════════════════════════════════════════════════╣
║ Status: {'✅ SUCCESS' if not self.metrics['errors'] else '❌ FAILED'}
║ Duration: {elapsed_time:.2f} seconds
║ Steps Completed: {', '.join(self.metrics['steps_completed'])}
║ Errors: {len(self.metrics['errors'])}
║ Warnings: {len(self.metrics['warnings'])}
╚══════════════════════════════════════════════════════════════╝
        """
        
        print(summary)
        self.logger.info(f"Pipeline completed in {elapsed_time:.2f} seconds")
        
        if self.metrics.get('extraction_stats'):
            stats = self.metrics['extraction_stats']
            print(f"\n📊 Data Statistics:")
            print(f"   - Total Records: {stats['total_rows']:,}")
            print(f"   - Sentiment Distribution: {stats['label_distribution']}")
        
        if self.metrics.get('output_files'):
            print(f"\n💾 Output Files:")
            for format_type, path in self.metrics['output_files'].items():
                print(f"   - {format_type}: {path}")
        
        if self.metrics.get('charts'):
            print(f"\n📈 Visualizations: {len(self.metrics['charts'])} charts generated")
    
    def run(self) -> bool:
        """
        Ejecuta el pipeline ETL completo
        
        Returns:
            True si el pipeline se ejecutó exitosamente
        """
        try:
            self.print_banner()
            
            # Fase 1: Extracción
            df_raw = self.extract_phase()
            
            # Fase 2: Transformación
            df_transformed = self.transform_phase(df_raw)
            
            # Fase 3: Carga
            output_paths = self.load_phase(df_transformed)
            
            # Fase 4: Visualización
            charts = self.visualization_phase()
            
            # Limpiar recursos
            if self.spark:
                SparkSessionManager.stop_session()
            
            self.print_summary()
            
            return True
            
        except KeyboardInterrupt:
            self.logger.warning("⚠️ Pipeline interrupted by user")
            self.metrics["errors"].append("User interruption")
            return False
            
        except Exception as e:
            self.logger.error(f"❌ Pipeline failed: {str(e)}")
            self.logger.error(traceback.format_exc())
            self.metrics["errors"].append(f"Pipeline: {str(e)}")
            
            self.print_summary()
            
            return False
        
        finally:
            # Asegurar que Spark se cierre
            if self.spark:
                try:
                    SparkSessionManager.stop_session()
                except:
                    pass


def main():
    """Función principal"""
    orchestrator = ETLOrchestrator()
    success = orchestrator.run()
    
    # Exit code
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

