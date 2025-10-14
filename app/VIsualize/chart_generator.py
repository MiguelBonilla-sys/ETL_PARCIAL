"""
Módulo mejorado de generación de gráficas para el pipeline ETL
Versión optimizada con las 5 gráficas obligatorias según especificaciones

Este módulo reemplaza el chart_generator.py existente con versiones mejoradas
de las gráficas que cumplen exactamente con los requisitos del proyecto.
"""

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from pathlib import Path
from sklearn.feature_extraction.text import CountVectorizer
import logging
import warnings
warnings.filterwarnings('ignore')

logger = logging.getLogger(__name__)

# Configuración de estilo global
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("viridis")


class ChartGenerator:
    """Generador de gráficas mejorado con estilo uniforme y especificaciones exactas"""
    
    def __init__(self, output_dir="charts"):
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.chart_files = []
    
    def generate_class_balance_chart(self, df):
        """
        Gráfica 1: Distribución de clases de sentimiento
        
        Especificación:
        - Usa la columna 'Label' del DataFrame de Spark
        - Calcula distribución de clases (0, 1) incluyendo valores nulos como "Missing"
        - Gráfica de barras con eje x: etiquetas (Missing, 1.0, 0.0)
        - Eje y: cantidad de registros
        - Título: "Distribución de clases de sentimiento"
        - Colores: Verde para Missing y 0.0, Rojo para 1.0
        - Guarda en: charts/balance_clases.png
        
        Args:
            df: Spark DataFrame con columna 'Label'
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📊 Generando Gráfica 1: Distribución de clases...")
        
        try:
            # Convertir a Pandas para visualización
            label_data = df.select("Label").toPandas()
            
            # Calcular distribución incluyendo nulos
            label_counts = label_data['Label'].value_counts().sort_index()
            null_count = label_data['Label'].isna().sum()
            
            # Crear datos para el gráfico
            categories = []
            counts = []
            colors = []
            
            # Agregar Missing si hay valores nulos
            if null_count > 0:
                categories.append('Missing')
                counts.append(null_count)
                colors.append('#2E8B57')  # Verde
            
            # Agregar las clases 1 y 0
            if 1 in label_counts.index:
                categories.append('1.0')
                counts.append(label_counts[1])
                colors.append('#DC143C')  # Rojo
            
            if 0 in label_counts.index:
                categories.append('0.0')
                counts.append(label_counts[0])
                colors.append('#2E8B57')  # Verde
            
            # Crear figura
            plt.figure(figsize=(10, 6))
            bars = plt.bar(categories, counts, color=colors, alpha=0.8, edgecolor='black', linewidth=1.2)
            
            # Añadir valores sobre las barras
            for bar, count in zip(bars, counts):
                height = bar.get_height()
                plt.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                        f'{count:,}', ha='center', va='bottom', fontweight='bold', fontsize=12)
            
            # Estilo
            plt.title("Distribución de clases de sentimiento", fontsize=16, fontweight='bold', pad=20)
            plt.xlabel("Etiquetas (0, 1)", fontsize=12)
            plt.ylabel("Cantidad de registros", fontsize=12)
            plt.grid(axis='y', alpha=0.3, linestyle='--')
            plt.tight_layout()
            
            # Guardar
            output_path = self.output_dir / "balance_clases.png"
            plt.savefig(output_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(str(output_path))
            logger.info(f"✅ Gráfica guardada: {output_path}")
            return str(output_path)
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de distribución de clases: {e}")
            return None
    
    def generate_missing_values_chart(self, df):
        """
        Gráfica 2: Columnas con valores nulos
        
        Especificación:
        - Calcula serie missing_counts para valores nulos en cada columna
        - Filtra columnas con valores nulos > 0 y ordena de mayor a menor
        - Gráfica de barras horizontal (sin seaborn, sin colores predeterminados)
        - Eje y: nombres de columnas, Eje x: número de valores nulos
        - Título: "Columnas con valores nulos"
        - Etiqueta eje x: "Número de valores nulos"
        - Guarda en: charts/valores_nulos.png
        
        Args:
            df: Spark DataFrame
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📊 Generando Gráfica 2: Valores nulos por columna...")
        
        try:
            from pyspark.sql.functions import col as spark_col
            
            # Calcular valores nulos por columna
            null_data = []
            for col_name in df.columns:
                null_count = df.filter(spark_col(col_name).isNull()).count()
                if null_count > 0:
                    null_data.append((col_name, null_count))
            
            if not null_data:
                logger.info("✅ No hay valores nulos en el dataset")
                return None
            
            # Convertir a DataFrame de Pandas y ordenar
            null_df = pd.DataFrame(null_data, columns=["Column", "Missing_Count"])
            null_df = null_df.sort_values("Missing_Count", ascending=True)
            
            # Crear figura
            fig, ax = plt.subplots(figsize=(12, max(6, len(null_df) * 0.4)))
            
            # Gráfico de barras horizontal
            bars = ax.barh(null_df["Column"], null_df["Missing_Count"], 
                          color='#FF6B6B', alpha=0.8, edgecolor='black', linewidth=1.2)
            
            # Añadir valores al final de cada barra
            for bar, count in zip(bars, null_df["Missing_Count"].values):
                width = bar.get_width()
                ax.text(width + width*0.01, bar.get_y() + bar.get_height()/2.,
                        f'{int(count):,}', ha='left', va='center', 
                        fontweight='bold', fontsize=10)
            
            # Estilo
            ax.set_title("Columnas con valores nulos", fontsize=16, fontweight='bold', pad=20)
            ax.set_xlabel("Número de valores nulos", fontsize=12)
            ax.set_ylabel("Columnas", fontsize=12)
            ax.grid(axis='x', alpha=0.3, linestyle='--')
            plt.tight_layout()
            
            # Guardar
            output_path = self.output_dir / "valores_nulos.png"
            plt.savefig(output_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(str(output_path))
            logger.info(f"✅ Gráfica guardada: {output_path}")
            return str(output_path)
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de valores nulos: {e}")
            return None
    
    def generate_label_trend_chart(self, df):
        """
        Gráfica 3: Comparación anual de sentimiento
        
        Especificación:
        - Usa DataFrame sentiment_by_year (años como filas, columnas 0 y 1)
        - Gráfico de barras agrupadas por año
        - Cada grupo tiene dos barras: negativas (0) y positivas (1)
        - Eje x: años, Eje y: número de noticias
        - Leyenda para identificar cada etiqueta
        - Título: "Comparación anual de sentimiento"
        - Guarda en: charts/evolucion_sentimiento.png
        
        Args:
            df: Spark DataFrame con columnas 'Date' y 'Label'
            
        Returns:
            str: Ruta del archivo generado
        """
        logger.info("📊 Generando Gráfica 3: Evolución del sentimiento...")
        
        try:
            # Convertir a Pandas
            data = df.select("Date", "Label").toPandas()
            
            # Convertir fecha
            data['Date'] = pd.to_datetime(data['Date'], errors='coerce')
            data = data.dropna(subset=['Date'])
            
            if len(data) == 0:
                logger.warning("⚠️ No hay fechas válidas para análisis temporal")
                return None
            
            # Extraer año
            data['Year'] = data['Date'].dt.year
            data = data.dropna(subset=['Year'])
            
            # Agrupar por año y sentimiento
            sentiment_by_year = data.groupby(['Year', 'Label']).size().unstack(fill_value=0)
            
            # Asegurar columnas 0 y 1
            if 0 not in sentiment_by_year.columns:
                sentiment_by_year[0] = 0
            if 1 not in sentiment_by_year.columns:
                sentiment_by_year[1] = 0
            
            # Crear figura
            fig, ax = plt.subplots(figsize=(12, 8))
            
            # Gráfico de barras agrupadas
            x = np.arange(len(sentiment_by_year.index))
            width = 0.35
            
            bars1 = ax.bar(x - width/2, sentiment_by_year[0], width, 
                          label='Negativas (0)', color='lightcoral', alpha=0.8, 
                          edgecolor='black', linewidth=1.2)
            bars2 = ax.bar(x + width/2, sentiment_by_year[1], width, 
                          label='Positivas (1)', color='lightblue', alpha=0.8, 
                          edgecolor='black', linewidth=1.2)
            
            # Añadir valores sobre las barras
            for bars in [bars1, bars2]:
                for bar in bars:
                    height = bar.get_height()
                    if height > 0:
                        ax.text(bar.get_x() + bar.get_width()/2., height,
                               f'{int(height):,}', ha='center', va='bottom', 
                               fontweight='bold', fontsize=9)
            
            # Estilo
            ax.set_title("Comparación anual de sentimiento", fontsize=16, fontweight='bold', pad=20)
            ax.set_xlabel("Años", fontsize=14)
            ax.set_ylabel("Número de noticias", fontsize=14)
            ax.set_xticks(x)
            ax.set_xticklabels(sentiment_by_year.index, rotation=45, ha='right')
            ax.legend(title="Sentimiento", fontsize=12, title_fontsize=12)
            ax.grid(axis='y', alpha=0.3, linestyle='--')
            plt.tight_layout()
            
            # Guardar
            output_path = self.output_dir / "evolucion_sentimiento.png"
            plt.savefig(output_path, dpi=300, bbox_inches='tight')
            plt.close()
            
            self.chart_files.append(str(output_path))
            logger.info(f"✅ Gráfica guardada: {output_path}")
            return str(output_path)
            
        except Exception as e:
            logger.error(f"❌ Error generando gráfica de comparación anual: {e}")
            return None
    
    def generate_ngrams_charts(self, df):
        """
        Gráficas 4 y 5: Top 20 unigramas y bigramas
        
        Especificación:
        Unigramas:
        - Usa lista top_unigrams (palabras más frecuentes)
        - Gráfico de barras horizontales con top 20
        - Eje y: palabras, Eje x: frecuencias
        - Ordenar de mayor a menor frecuencia
        - Título: "Top unigrams"
        - Guarda en: charts/top_unigrams.png
        
        Bigramas:
        - Usa lista top_bigrams (pares de palabras más frecuentes)
        - Gráfico de barras horizontales con top 20
        - Eje y: bigramas, Eje x: frecuencias
        - Ordenar de mayor a menor frecuencia
        - Título: "Top bigrams"
        - Guarda en: charts/top_bigrams.png
        
        Args:
            df: Spark DataFrame con columna 'all_news' o columnas Top1-Top25
            
        Returns:
            list: Lista de rutas de archivos generados
        """
        logger.info("📊 Generando Gráficas 4 y 5: N-grams...")
        
        generated_files = []
        
        try:
            # Obtener columnas de noticias
            if 'all_news' in df.columns:
                news_data = df.select("all_news").toPandas()
                all_text = news_data["all_news"].dropna().astype(str).tolist()
            else:
                news_columns = [col for col in df.columns if col.startswith('Top')]
                news_data = df.select(*news_columns).toPandas()
                all_text = []
                for col in news_columns:
                    texts = news_data[col].dropna().astype(str).tolist()
                    all_text.extend([t for t in texts if t and t.strip() and t != 'nan'])
            
            if not all_text:
                logger.warning("⚠️ No hay texto suficiente para análisis de n-grams")
                return []
            
            # Gráfica 4: Unigramas
            try:
                vectorizer = CountVectorizer(
                    stop_words='english',
                    ngram_range=(1, 1),
                    min_df=1,
                    max_df=0.95
                )
                
                X = vectorizer.fit_transform(all_text)
                word_freq = pd.Series(
                    X.sum(axis=0).A1,
                    index=vectorizer.get_feature_names_out()
                ).sort_values(ascending=False).head(20)
                
                if not word_freq.empty:
                    fig, ax = plt.subplots(figsize=(12, 8))
                    word_freq_sorted = word_freq.sort_values(ascending=True)
                    bars = ax.barh(word_freq_sorted.index, word_freq_sorted.values,
                                  color='#87CEEB', alpha=0.8, edgecolor='black', linewidth=1.2)
                    
                    for bar, freq in zip(bars, word_freq_sorted.values):
                        width = bar.get_width()
                        ax.text(width + width*0.01, bar.get_y() + bar.get_height()/2.,
                                f'{int(freq):,}', ha='left', va='center', 
                                fontweight='bold', fontsize=10)
                    
                    ax.set_title("Top unigrams", fontsize=16, fontweight='bold', pad=20)
                    ax.set_xlabel("Frecuencias", fontsize=12)
                    ax.set_ylabel("Palabras", fontsize=12)
                    ax.grid(axis='x', alpha=0.3, linestyle='--')
                    plt.tight_layout()
                    
                    output_path = self.output_dir / "top_unigrams.png"
                    plt.savefig(output_path, dpi=300, bbox_inches='tight')
                    plt.close()
                    
                    generated_files.append(str(output_path))
                    self.chart_files.append(str(output_path))
                    logger.info(f"✅ Gráfica guardada: {output_path}")
            
            except Exception as e:
                logger.error(f"❌ Error generando unigramas: {e}")
            
            # Gráfica 5: Bigramas
            try:
                vectorizer = CountVectorizer(
                    stop_words='english',
                    ngram_range=(2, 2),
                    min_df=1,
                    max_df=0.95
                )
                
                X = vectorizer.fit_transform(all_text)
                bigram_freq = pd.Series(
                    X.sum(axis=0).A1,
                    index=vectorizer.get_feature_names_out()
                ).sort_values(ascending=False).head(20)
                
                if not bigram_freq.empty:
                    fig, ax = plt.subplots(figsize=(12, 8))
                    bigram_freq_sorted = bigram_freq.sort_values(ascending=True)
                    bars = ax.barh(bigram_freq_sorted.index, bigram_freq_sorted.values,
                                  color='#FFB6C1', alpha=0.8, edgecolor='black', linewidth=1.2)
                    
                    for bar, freq in zip(bars, bigram_freq_sorted.values):
                        width = bar.get_width()
                        ax.text(width + width*0.01, bar.get_y() + bar.get_height()/2.,
                                f'{int(freq):,}', ha='left', va='center', 
                                fontweight='bold', fontsize=10)
                    
                    ax.set_title("Top bigrams", fontsize=16, fontweight='bold', pad=20)
                    ax.set_xlabel("Frecuencias", fontsize=12)
                    ax.set_ylabel("Bigramas", fontsize=12)
                    ax.grid(axis='x', alpha=0.3, linestyle='--')
                    plt.tight_layout()
                    
                    output_path = self.output_dir / "top_bigrams.png"
                    plt.savefig(output_path, dpi=300, bbox_inches='tight')
                    plt.close()
                    
                    generated_files.append(str(output_path))
                    self.chart_files.append(str(output_path))
                    logger.info(f"✅ Gráfica guardada: {output_path}")
            
            except Exception as e:
                logger.error(f"❌ Error generando bigramas: {e}")
            
            return generated_files
            
        except Exception as e:
            logger.error(f"❌ Error generando gráficas de n-grams: {e}")
            return []
    
    def generate_all_charts(self, df):
        """
        Genera todas las 5 gráficas obligatorias del proyecto
        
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
        
        # 2. Valores nulos
        file_path = self.generate_missing_values_chart(df)
        if file_path:
            all_files.append(file_path)
        
        # 3. Evolución del sentimiento
        file_path = self.generate_label_trend_chart(df)
        if file_path:
            all_files.append(file_path)
        
        # 4 y 5. N-grams
        ngram_files = self.generate_ngrams_charts(df)
        all_files.extend(ngram_files)
        
        logger.info(f"✅ Generadas {len(all_files)} gráficas exitosamente")
        return all_files