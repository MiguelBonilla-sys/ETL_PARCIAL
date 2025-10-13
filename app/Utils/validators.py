"""
Validadores de calidad de datos para el pipeline ETL
"""
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, when, isnan, isnull
from typing import Dict, List, Any, Optional, Tuple
import logging
from datetime import datetime

logger = logging.getLogger(__name__)


class DataValidator:
    """Validador de calidad de datos con reglas de negocio"""
    
    def __init__(self, df: DataFrame, config: Optional[Dict[str, Any]] = None):
        """
        Inicializa el validador
        
        Args:
            df: DataFrame a validar
            config: Configuración de validación
        """
        self.df = df
        self.config = config or {}
        self.validation_results = {
            "passed": [],
            "failed": [],
            "warnings": []
        }
    
    def validate_schema(self, expected_columns: List[str]) -> bool:
        """
        Valida que el schema contenga las columnas esperadas
        
        Args:
            expected_columns: Lista de columnas esperadas
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating schema...")
        
        actual_columns = set(self.df.columns)
        expected_set = set(expected_columns)
        
        missing_columns = expected_set - actual_columns
        extra_columns = actual_columns - expected_set
        
        if missing_columns:
            self.validation_results["failed"].append({
                "rule": "schema_validation",
                "message": f"Missing columns: {missing_columns}"
            })
            logger.error(f"❌ Missing columns: {missing_columns}")
            return False
        
        if extra_columns:
            self.validation_results["warnings"].append({
                "rule": "schema_validation",
                "message": f"Extra columns found: {extra_columns}"
            })
            logger.warning(f"⚠️ Extra columns: {extra_columns}")
        
        self.validation_results["passed"].append({
            "rule": "schema_validation",
            "message": "All expected columns present"
        })
        logger.info("✅ Schema validation passed")
        return True
    
    def validate_data_types(self, type_mapping: Dict[str, str]) -> bool:
        """
        Valida los tipos de datos de las columnas
        
        Args:
            type_mapping: Mapeo de columna -> tipo esperado
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating data types...")
        
        type_mismatches = []
        
        for col_name, expected_type in type_mapping.items():
            if col_name in self.df.columns:
                actual_type = dict(self.df.dtypes)[col_name]
                if expected_type.lower() not in actual_type.lower():
                    type_mismatches.append({
                        "column": col_name,
                        "expected": expected_type,
                        "actual": actual_type
                    })
        
        if type_mismatches:
            self.validation_results["failed"].append({
                "rule": "data_type_validation",
                "message": f"Type mismatches: {type_mismatches}"
            })
            logger.error(f"❌ Type mismatches found: {type_mismatches}")
            return False
        
        self.validation_results["passed"].append({
            "rule": "data_type_validation",
            "message": "All data types match"
        })
        logger.info("✅ Data type validation passed")
        return True
    
    def validate_null_thresholds(self, thresholds: Dict[str, float]) -> bool:
        """
        Valida que los valores nulos no excedan los umbrales
        
        Args:
            thresholds: Mapeo de columna -> porcentaje máximo de nulos (0-100)
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating null thresholds...")
        
        total_rows = self.df.count()
        violations = []
        
        for col_name, max_null_pct in thresholds.items():
            if col_name in self.df.columns:
                null_count = self.df.filter(col(col_name).isNull()).count()
                null_pct = (null_count / total_rows) * 100
                
                if null_pct > max_null_pct:
                    violations.append({
                        "column": col_name,
                        "null_percentage": round(null_pct, 2),
                        "threshold": max_null_pct
                    })
        
        if violations:
            self.validation_results["failed"].append({
                "rule": "null_threshold_validation",
                "message": f"Null threshold violations: {violations}"
            })
            logger.error(f"❌ Null threshold violations: {violations}")
            return False
        
        self.validation_results["passed"].append({
            "rule": "null_threshold_validation",
            "message": "All null thresholds within limits"
        })
        logger.info("✅ Null threshold validation passed")
        return True
    
    def validate_date_range(self, date_column: str, 
                           min_date: Optional[datetime] = None,
                           max_date: Optional[datetime] = None) -> bool:
        """
        Valida que las fechas estén dentro del rango esperado
        
        Args:
            date_column: Nombre de la columna de fecha
            min_date: Fecha mínima esperada
            max_date: Fecha máxima esperada
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating date range...")
        
        if date_column not in self.df.columns:
            self.validation_results["failed"].append({
                "rule": "date_range_validation",
                "message": f"Date column '{date_column}' not found"
            })
            return False
        
        date_stats = self.df.select(
            col(date_column).cast("date").alias("date")
        ).agg(
            {"date": "min", "date": "max"}
        ).collect()[0]
        
        actual_min = date_stats["min(date)"]
        actual_max = date_stats["max(date)"]
        
        violations = []
        
        if min_date and actual_min < min_date:
            violations.append(f"Min date {actual_min} is before {min_date}")
        
        if max_date and actual_max > max_date:
            violations.append(f"Max date {actual_max} is after {max_date}")
        
        if violations:
            self.validation_results["failed"].append({
                "rule": "date_range_validation",
                "message": f"Date range violations: {violations}"
            })
            logger.error(f"❌ Date range violations: {violations}")
            return False
        
        self.validation_results["passed"].append({
            "rule": "date_range_validation",
            "message": f"Date range valid: {actual_min} to {actual_max}"
        })
        logger.info(f"✅ Date range validation passed: {actual_min} to {actual_max}")
        return True
    
    def validate_sentiment_labels(self, label_column: str, valid_labels: List[Any]) -> bool:
        """
        Valida que las etiquetas de sentimiento sean válidas
        
        Args:
            label_column: Nombre de la columna de etiquetas
            valid_labels: Lista de etiquetas válidas
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating sentiment labels...")
        
        if label_column not in self.df.columns:
            self.validation_results["failed"].append({
                "rule": "sentiment_label_validation",
                "message": f"Label column '{label_column}' not found"
            })
            return False
        
        distinct_labels = [row[label_column] for row in 
                          self.df.select(label_column).distinct().collect()]
        
        invalid_labels = set(distinct_labels) - set(valid_labels)
        
        if invalid_labels:
            self.validation_results["failed"].append({
                "rule": "sentiment_label_validation",
                "message": f"Invalid labels found: {invalid_labels}"
            })
            logger.error(f"❌ Invalid labels: {invalid_labels}")
            return False
        
        self.validation_results["passed"].append({
            "rule": "sentiment_label_validation",
            "message": f"All labels valid: {distinct_labels}"
        })
        logger.info(f"✅ Sentiment label validation passed")
        return True
    
    def validate_news_count_consistency(self, news_columns: List[str], 
                                       count_column: str) -> bool:
        """
        Valida que el conteo de noticias sea consistente
        
        Args:
            news_columns: Lista de columnas de noticias
            count_column: Columna con el conteo
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating news count consistency...")
        
        # Contar noticias no vacías
        count_expr = sum([
            when((col(c).isNotNull()) & (col(c) != ""), 1).otherwise(0)
            for c in news_columns if c in self.df.columns
        ])
        
        df_with_calc = self.df.withColumn("calculated_count", count_expr)
        
        inconsistencies = df_with_calc.filter(
            col("calculated_count") != col(count_column)
        ).count()
        
        if inconsistencies > 0:
            self.validation_results["warnings"].append({
                "rule": "news_count_consistency",
                "message": f"Found {inconsistencies} rows with inconsistent news counts"
            })
            logger.warning(f"⚠️ {inconsistencies} rows with inconsistent counts")
        else:
            self.validation_results["passed"].append({
                "rule": "news_count_consistency",
                "message": "News count is consistent"
            })
            logger.info("✅ News count consistency validation passed")
        
        return True
    
    def validate_row_count(self, expected_min: int, expected_max: Optional[int] = None) -> bool:
        """
        Valida que el número de filas esté dentro del rango esperado
        
        Args:
            expected_min: Número mínimo de filas esperado
            expected_max: Número máximo de filas esperado (opcional)
            
        Returns:
            True si pasa la validación
        """
        logger.info("🔍 Validating row count...")
        
        actual_count = self.df.count()
        
        if actual_count < expected_min:
            self.validation_results["failed"].append({
                "rule": "row_count_validation",
                "message": f"Row count {actual_count} is below minimum {expected_min}"
            })
            logger.error(f"❌ Row count too low: {actual_count} < {expected_min}")
            return False
        
        if expected_max and actual_count > expected_max:
            self.validation_results["failed"].append({
                "rule": "row_count_validation",
                "message": f"Row count {actual_count} exceeds maximum {expected_max}"
            })
            logger.error(f"❌ Row count too high: {actual_count} > {expected_max}")
            return False
        
        self.validation_results["passed"].append({
            "rule": "row_count_validation",
            "message": f"Row count {actual_count:,} is within expected range"
        })
        logger.info(f"✅ Row count validation passed: {actual_count:,} rows")
        return True
    
    def generate_validation_report(self) -> Dict[str, Any]:
        """
        Genera un reporte completo de validación
        
        Returns:
            Diccionario con el reporte de validación
        """
        logger.info("📊 Generating validation report...")
        
        total_checks = (len(self.validation_results["passed"]) + 
                       len(self.validation_results["failed"]) + 
                       len(self.validation_results["warnings"]))
        
        report = {
            "timestamp": datetime.now().isoformat(),
            "total_checks": total_checks,
            "passed": len(self.validation_results["passed"]),
            "failed": len(self.validation_results["failed"]),
            "warnings": len(self.validation_results["warnings"]),
            "success_rate": (len(self.validation_results["passed"]) / total_checks * 100) if total_checks > 0 else 0,
            "details": self.validation_results
        }
        
        logger.info(f"✅ Validation report generated")
        logger.info(f"   Passed: {report['passed']}/{total_checks}")
        logger.info(f"   Failed: {report['failed']}/{total_checks}")
        logger.info(f"   Warnings: {report['warnings']}/{total_checks}")
        
        return report
    
    def run_all_validations(self) -> Tuple[bool, Dict[str, Any]]:
        """
        Ejecuta todas las validaciones configuradas
        
        Returns:
            Tupla de (éxito, reporte)
        """
        logger.info("🚀 Running all validations...")
        
        # Aquí se pueden agregar todas las validaciones por defecto
        # Por ahora retornamos el reporte
        
        report = self.generate_validation_report()
        success = len(self.validation_results["failed"]) == 0
        
        return success, report
