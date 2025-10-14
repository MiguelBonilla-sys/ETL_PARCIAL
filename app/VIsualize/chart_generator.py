"""
Generador de gráficas mejorado para el pipeline ETL.
Implementa las 5 gráficas obligatorias con estilo uniforme, en español y optimizado.
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from pathlib import Path
import logging
from collections import Counter
import re
from sklearn.feature_extraction.text import CountVectorizer

from app.config.plot_utils import (
    init_chart, save_chart, set_chart_style, 
    add_value_labels, add_percentage_labels,
    CLASS_COLORS, SENTIMENT_COLORS
)

logger = logging.getLogger(__name__)

# Configuración de estilo global
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("viridis")

class ChartGenerator:
    """Generador de gráficas con estilo uniforme y eficiencia optimizada."""
    
    def __init__(self, output_dir="Output/charts"):
        self.output_dir = output_dir
        self.chart_files = []
        
        # Crear directorio si no existe
        Path(self.output_dir).mkdir(parents=True, exist_ok=True)
    
    def generate_class_balance_chart(self, df):
        """
        Genera gráfica de distribución de clases de sentimiento.
        
        Args:
            df: Spark DataFrame con columna 'Label'
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📊 Generando gráfica de distribución de clases...")
        
        try:
            # Convertir a Pandas para visualización
            label_data = df.groupBy("Label").count().toPandas()
            label_data["Label"] = label_data["Label"].fillna("Missing")
            
            # Configurar gráfica
            plt.figure(figsize=(10, 6))
            
            # Crear barras con colores específicos
            bars = plt.bar(label_data["Label"].astype(str), label_data["count"], 
                          color=['#2E8B57', '#DC143C'], alpha=0.8)
            
            # Añadir etiquetas de valores
            for bar, count in zip(bars, label_data["count"]):
                height = bar.get_height()
                plt.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                        f'{count:,}', ha='center', va='bottom', fontweight='bold')
            
            # Aplicar estilo
            plt.title("Distribución de clases de sentimiento", fontsize=16, fontweight='bold')
            plt.xlabel("Etiquetas (0, 1)", fontsize=12)
            plt.ylabel("Cantidad de registros", fontsize=12)
            plt.grid(axis='y', alpha=0.3)
            plt.tight_layout()
            
            # Guardar
            file_path = f"{self.output_dir}/balance_clases.png"
            plt.savefig(file_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(file_path)
            logger.info(f"✅ Gráfica guardada: {file_path}")
            return file_path
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de distribución de clases: {e}")
            return None
    
    def generate_label_trend_chart(self, df):
        """
        Genera gráfica de comparación anual de sentimiento con barras agrupadas.
        
        Args:
            df: Spark DataFrame con columnas 'Date' y 'Label'
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📈 Generando gráfica de comparación anual de sentimiento...")
        
        try:
            # Convertir Spark DataFrame a Pandas para procesamiento más directo
            data = df.select("Date", "Label").toPandas()
            
            # Paso 1: Usar la columna Date original y convertirla al formato de fecha adecuado
            data['Date'] = pd.to_datetime(data['Date'], format='mixed', errors='coerce')
            
            # Filtrar filas con fechas válidas antes de extraer el año
            data = data.dropna(subset=['Date'])
            
            # Verificar que la columna Date sea de tipo datetime
            if not pd.api.types.is_datetime64_any_dtype(data['Date']):
                logger.warning("⚠️ La columna Date no es de tipo datetime, intentando conversión adicional")
                data['Date'] = pd.to_datetime(data['Date'], errors='coerce')
                data = data.dropna(subset=['Date'])
            
            # Paso 2: Extraer el año de la fecha usando dt.year
            data['Year'] = data['Date'].dt.year
            
            # Filtrar filas con años válidos
            data = data.dropna(subset=['Year'])
            
            # Paso 3: Agrupar por año y sentimiento, contando noticias
            sentiment_by_year = data.groupby(['Year', 'Label']).size().unstack(fill_value=0)
            
            if sentiment_by_year.empty:
                logger.warning("⚠️ No hay datos de año válidos para la comparación")
                return None
            
            # Asegurar que tenemos columnas 0 y 1
            if 0 not in sentiment_by_year.columns:
                sentiment_by_year[0] = 0
            if 1 not in sentiment_by_year.columns:
                sentiment_by_year[1] = 0
            
            # Paso 4: Generar gráfico de barras agrupadas
            ax = sentiment_by_year.plot(kind='bar', figsize=(12, 8), color=['lightcoral', 'lightblue'])
            
            # Paso 5: Personalizar el gráfico
            ax.set_title("Comparación anual de sentimiento", fontsize=16)
            ax.set_xlabel("Años", fontsize=14)
            ax.set_ylabel("Número de noticias", fontsize=14)
            ax.set_xticklabels(sentiment_by_year.index, rotation=45, ha='right')
            
            # Paso 6: Añadir leyenda para identificar las barras
            ax.legend(["Negativas (0)", "Positivas (1)"], title="Sentimiento", fontsize=12)
            
            # Paso 7: Ajustar el gráfico para que se vea bien
            plt.tight_layout()
            
            # Guardar el gráfico
            file_path = f"{self.output_dir}/evolucion_sentimiento.png"
            plt.savefig(file_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(file_path)
            logger.info(f"✅ Gráfica guardada: {file_path}")
            return file_path
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de comparación anual: {e}")
            return None
    
    def generate_missing_values_chart(self, df):
        """
        Genera gráfica de barras horizontal con columnas que tienen valores nulos.
        
        Args:
            df: Spark DataFrame
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📊 Generando gráfica de valores nulos...")
        
        try:
            from pyspark.sql.functions import col
            
            # Calcular valores nulos por columna
            null_data = []
            
            for col_name in df.columns:
                null_count = df.filter(col(col_name).isNull()).count()
                null_data.append((col_name, null_count))
            
            # Convertir a DataFrame de Pandas
            null_df = pd.DataFrame(null_data, columns=["Column", "Missing_Count"])
            
            # Filtrar columnas con valores nulos > 0 y ordenar de mayor a menor
            null_df = null_df[null_df["Missing_Count"] > 0].sort_values("Missing_Count", ascending=True)
            
            if null_df.empty:
                logger.info("✅ No hay valores faltantes en el dataset")
                return None
            
            # Configurar gráfica
            plt.figure(figsize=(12, max(6, len(null_df) * 0.4)))
            
            # Crear gráfica de barras horizontal (sin seaborn ni colores predeterminados)
            bars = plt.barh(null_df["Column"], null_df["Missing_Count"], 
                          color='#FF6B6B', alpha=0.8)
            
            # Añadir etiquetas de valores
            for bar, count in zip(bars, null_df["Missing_Count"]):
                width = bar.get_width()
                plt.text(width + width*0.01, bar.get_y() + bar.get_height()/2.,
                        f'{count:,}', ha='left', va='center', 
                        fontweight='bold', fontsize=10)
            
            # Aplicar estilo
            plt.title("Columnas con valores nulos", fontsize=16, fontweight='bold')
            plt.xlabel("Número de valores nulos", fontsize=12)
            plt.ylabel("Columnas", fontsize=12)
            plt.grid(axis='x', alpha=0.3)
            plt.tight_layout()
            
            # Guardar
            file_path = f"{self.output_dir}/valores_nulos.png"
            plt.savefig(file_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(file_path)
            logger.info(f"✅ Gráfica guardada: {file_path}")
            return file_path
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de valores nulos: {e}")
            return None
    
    def generate_ngrams_charts(self, df):
        """
        Genera gráficas de top 20 unigramas y bigramas más frecuentes.
        
        Args:
            df: Spark DataFrame con columna 'all_news'
            
        Returns:
            list: Lista de rutas de archivos generados
        """
        logger.info("📝 Generando gráficas de n-grams...")
        
        try:
            # Obtener texto de noticias
            news_data = df.select("all_news").toPandas()
            news_data["all_news"] = news_data["all_news"].fillna("").astype(str)
            
            # Limpiar texto
            news_data["all_news"] = (news_data["all_news"]
                                   .str.lower()
                                   .str.replace(r"[^\w\s]", " ", regex=True)
                                   .str.replace(r"\s+", " ", regex=True))
            
            corpus = news_data["all_news"].tolist()
            
            if not any(corpus):
                logger.warning("⚠️ No hay texto válido para análisis de n-grams")
                return []
            
            generated_files = []
            
            # Unigramas - Top 20
            try:
                uni_vectorizer = CountVectorizer(
                    stop_words="english", 
                    ngram_range=(1, 1), 
                    min_df=5,
                    max_features=1000
                )
                uni_matrix = uni_vectorizer.fit_transform(corpus)
                uni_freq = pd.Series(
                    uni_matrix.sum(axis=0).A1, 
                    index=uni_vectorizer.get_feature_names_out()
                ).sort_values(ascending=False).head(20)
                
                if not uni_freq.empty:
                    plt.figure(figsize=(12, 8))
                    uni_freq.sort_values().plot(kind="barh", color="#87CEEB")
                    plt.title("Top unigrams", fontsize=16, fontweight='bold')
                    plt.xlabel("Frecuencias", fontsize=12)
                    plt.ylabel("Palabras", fontsize=12)
                    plt.grid(axis='x', alpha=0.3)
                    plt.tight_layout()
                    
                    file_path = f"{self.output_dir}/top_unigrams.png"
                    plt.savefig(file_path, dpi=300, bbox_inches='tight')
                    plt.close()
                    
                    generated_files.append(file_path)
                    self.chart_files.append(file_path)
                    logger.info(f"✅ Gráfica guardada: {file_path}")
                
            except Exception as e:
                logger.error(f"❌ Error generando unigramas: {e}")
            
            # Bigramas - Top 20
            try:
                bi_vectorizer = CountVectorizer(
                    stop_words="english", 
                    ngram_range=(2, 2), 
                    min_df=5,
                    max_features=1000
                )
                bi_matrix = bi_vectorizer.fit_transform(corpus)
                bi_freq = pd.Series(
                    bi_matrix.sum(axis=0).A1, 
                    index=bi_vectorizer.get_feature_names_out()
                ).sort_values(ascending=False).head(20)
                
                if not bi_freq.empty:
                    plt.figure(figsize=(12, 8))
                    bi_freq.sort_values().plot(kind="barh", color="#FFB6C1")
                    plt.title("Top bigrams", fontsize=16, fontweight='bold')
                    plt.xlabel("Frecuencias", fontsize=12)
                    plt.ylabel("Bigramas", fontsize=12)
                    plt.grid(axis='x', alpha=0.3)
                    plt.tight_layout()
                    
                    file_path = f"{self.output_dir}/top_bigrams.png"
                    plt.savefig(file_path, dpi=300, bbox_inches='tight')
                    plt.close()
                    
                    generated_files.append(file_path)
                    self.chart_files.append(file_path)
                    logger.info(f"✅ Gráfica guardada: {file_path}")
                
            except Exception as e:
                logger.error(f"❌ Error generando bigramas: {e}")
            
            return generated_files
            
        except Exception as e:
            logger.error(f"❌ Error generando gráficas de n-grams: {e}")
            return []
    
    
    def generate_all_charts(self, df):
        """
        Genera todas las gráficas obligatorias.
        
        Args:
            df: Spark DataFrame procesado
            
        Returns:
            list: Lista de rutas de archivos generados
        """
        logger.info("🎨 Generando todas las gráficas obligatorias...")
        
        all_files = []
        
        # 1. Distribución de clases
        file_path = self.generate_class_balance_chart(df)
        if file_path:
            all_files.append(file_path)
        
        # 2. Comparación anual de sentimiento
        file_path = self.generate_label_trend_chart(df)
        if file_path:
            all_files.append(file_path)
        
        # 3. Valores nulos por columna
        file_path = self.generate_missing_values_chart(df)
        if file_path:
            all_files.append(file_path)
        
        # 4. N-grams (unigramas y bigramas)
        ngram_files = self.generate_ngrams_charts(df)
        all_files.extend(ngram_files)
        
        logger.info(f"✅ Generadas {len(all_files)} gráficas exitosamente")
        return all_files
