"""
Módulo de visualización para análisis de sentimiento
"""
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import sqlite3
from pathlib import Path
from typing import Optional, Dict, Any, List
import logging
import sys

# Try to import wordcloud, if not available, create a mock
try:
    from wordcloud import WordCloud
    WORDCLOUD_AVAILABLE = True
except ImportError:
    WORDCLOUD_AVAILABLE = False
    print("⚠️ WordCloud not available. Word cloud visualizations will be skipped.")

sys.path.append(str(Path(__file__).parent.parent.parent))
from app.config.config import OUTPUTS_DIR, CHARTS_DIR, OUTPUT_CONFIG, VIZ_CONFIG

logger = logging.getLogger(__name__)

# Configurar estilo
plt.style.use(VIZ_CONFIG["style"])
sns.set_palette(VIZ_CONFIG["color_palette"])


class SentimentVisualizer:
    """Genera visualizaciones para análisis de sentimiento"""
    
    def __init__(self, data_source: Optional[str] = None):
        """
        Inicializa el visualizador
        
        Args:
            data_source: Ruta a la base de datos o DataFrame
        """
        self.data_source = data_source or str(OUTPUTS_DIR / OUTPUT_CONFIG["sqlite_db"])
        self.df = None
        self.charts_created = []
        
        # Crear directorio de gráficas
        CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    
    def load_data(self) -> pd.DataFrame:
        """Carga los datos desde SQLite"""
        logger.info(f"📂 Loading data from: {self.data_source}")
        
        try:
            conn = sqlite3.connect(self.data_source)
            query = f"SELECT * FROM {OUTPUT_CONFIG['table_name']}"
            self.df = pd.read_sql_query(query, conn, parse_dates=['Date'])
            conn.close()
            
            logger.info(f"✅ Data loaded: {len(self.df):,} rows")
            return self.df
            
        except Exception as e:
            logger.error(f"❌ Error loading data: {str(e)}")
            raise
    
    def sentiment_distribution_plot(self) -> str:
        """Crea gráfico de distribución de sentimientos"""
        logger.info("📊 Creating sentiment distribution plot...")
        
        fig, axes = plt.subplots(1, 3, figsize=(15, 5))
        fig.suptitle('Sentiment Distribution Analysis', fontsize=16, fontweight='bold')
        
        # 1. Pie chart
        sentiment_counts = self.df['sentiment'].value_counts()
        colors = ['#2ecc71', '#e74c3c', '#95a5a6']
        axes[0].pie(sentiment_counts.values, labels=sentiment_counts.index, 
                   autopct='%1.1f%%', colors=colors, startangle=90)
        axes[0].set_title('Overall Distribution')
        
        # 2. Bar chart
        sns.countplot(data=self.df, x='sentiment', ax=axes[1], palette='viridis')
        axes[1].set_title('Count by Sentiment')
        axes[1].set_xlabel('Sentiment')
        axes[1].set_ylabel('Count')
        
        # 3. Distribution over time
        sentiment_time = self.df.groupby(['Date', 'sentiment']).size().unstack(fill_value=0)
        sentiment_time.rolling(window=30).mean().plot(ax=axes[2], alpha=0.7)
        axes[2].set_title('30-Day Moving Average')
        axes[2].set_xlabel('Date')
        axes[2].set_ylabel('Count')
        axes[2].legend(title='Sentiment')
        
        plt.tight_layout()
        
        output_path = CHARTS_DIR / "sentiment_distribution.png"
        plt.savefig(output_path, dpi=VIZ_CONFIG["dpi"], bbox_inches='tight')
        plt.close()
        
        logger.info(f"✅ Chart saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def temporal_sentiment_analysis(self) -> str:
        """Análisis temporal de sentimientos"""
        logger.info("📈 Creating temporal sentiment analysis...")
        
        fig, axes = plt.subplots(2, 2, figsize=(16, 10))
        fig.suptitle('Temporal Sentiment Analysis', fontsize=16, fontweight='bold')
        
        # 1. Sentiment by year
        yearly_sentiment = self.df.groupby([pd.to_datetime(self.df['Date']).dt.year, 'sentiment']).size().unstack(fill_value=0)
        yearly_sentiment.plot(kind='bar', stacked=True, ax=axes[0, 0], colormap='viridis')
        axes[0, 0].set_title('Yearly Sentiment Distribution')
        axes[0, 0].set_xlabel('Year')
        axes[0, 0].set_ylabel('Count')
        axes[0, 0].tick_params(axis='x', rotation=45)
        
        # 2. Monthly patterns
        self.df['month'] = pd.to_datetime(self.df['Date']).dt.month
        monthly_sentiment = self.df.groupby(['month', 'sentiment']).size().unstack(fill_value=0)
        monthly_sentiment.plot(ax=axes[0, 1], marker='o')
        axes[0, 1].set_title('Monthly Sentiment Patterns')
        axes[0, 1].set_xlabel('Month')
        axes[0, 1].set_ylabel('Count')
        
        # 3. Weekday patterns
        self.df['weekday'] = pd.to_datetime(self.df['Date']).dt.dayofweek
        weekday_sentiment = self.df.groupby(['weekday', 'sentiment']).size().unstack(fill_value=0)
        weekday_sentiment.plot(kind='bar', ax=axes[1, 0])
        axes[1, 0].set_title('Weekday Sentiment Patterns')
        axes[1, 0].set_xlabel('Day of Week (0=Monday)')
        axes[1, 0].set_ylabel('Count')
        
        # 4. Sentiment trend
        self.df['date_numeric'] = pd.to_datetime(self.df['Date']).astype(int) / 10**9
        sentiment_numeric = self.df['sentiment'].map({'positive': 1, 'negative': 0}).fillna(0.5)
        
        z = np.polyfit(self.df['date_numeric'], sentiment_numeric, 1)
        p = np.poly1d(z)
        
        axes[1, 1].scatter(self.df['Date'], sentiment_numeric, alpha=0.3)
        axes[1, 1].plot(self.df['Date'], p(self.df['date_numeric']), 'r-', linewidth=2)
        axes[1, 1].set_title('Sentiment Trend Over Time')
        axes[1, 1].set_xlabel('Date')
        axes[1, 1].set_ylabel('Sentiment Score')
        axes[1, 1].tick_params(axis='x', rotation=45)
        
        plt.tight_layout()
        
        output_path = CHARTS_DIR / "temporal_analysis.png"
        plt.savefig(output_path, dpi=VIZ_CONFIG["dpi"], bbox_inches='tight')
        plt.close()
        
        logger.info(f"✅ Chart saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def word_frequency_cloud(self) -> str:
        """Genera nube de palabras por sentimiento"""
        logger.info("☁️ Creating word clouds...")
        
        if not WORDCLOUD_AVAILABLE:
            logger.warning("⚠️ WordCloud not available, creating alternative visualization...")
            return self._create_word_frequency_alternative()
        
        fig, axes = plt.subplots(1, 2, figsize=(16, 8))
        fig.suptitle('Word Frequency Analysis by Sentiment', fontsize=16, fontweight='bold')
        
        # Palabras positivas
        positive_text = ' '.join(self.df[self.df['sentiment'] == 'positive']['all_news'].fillna(''))
        if positive_text:
            wc_positive = WordCloud(width=800, height=400, background_color='white', 
                                   colormap='Greens').generate(positive_text)
            axes[0].imshow(wc_positive, interpolation='bilinear')
            axes[0].set_title('Positive Sentiment Words')
            axes[0].axis('off')
        
        # Palabras negativas
        negative_text = ' '.join(self.df[self.df['sentiment'] == 'negative']['all_news'].fillna(''))
        if negative_text:
            wc_negative = WordCloud(width=800, height=400, background_color='white', 
                                   colormap='Reds').generate(negative_text)
            axes[1].imshow(wc_negative, interpolation='bilinear')
            axes[1].set_title('Negative Sentiment Words')
            axes[1].axis('off')
        
        plt.tight_layout()
        
        output_path = CHARTS_DIR / "word_clouds.png"
        plt.savefig(output_path, dpi=VIZ_CONFIG["dpi"], bbox_inches='tight')
        plt.close()
        
        logger.info(f"✅ Chart saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def _create_word_frequency_alternative(self) -> str:
        """Crea visualización alternativa cuando WordCloud no está disponible"""
        logger.info("📊 Creating alternative word frequency visualization...")
        
        fig, axes = plt.subplots(2, 2, figsize=(16, 10))
        fig.suptitle('Word Frequency Analysis by Sentiment (Alternative)', fontsize=16, fontweight='bold')
        
        # Top words for positive sentiment
        positive_text = ' '.join(self.df[self.df['sentiment'] == 'positive']['all_news'].fillna(''))
        if positive_text:
            words = positive_text.lower().split()
            word_freq = pd.Series(words).value_counts().head(20)
            word_freq.plot(kind='barh', ax=axes[0, 0], color='green', alpha=0.7)
            axes[0, 0].set_title('Top 20 Positive Words')
            axes[0, 0].set_xlabel('Frequency')
        
        # Top words for negative sentiment
        negative_text = ' '.join(self.df[self.df['sentiment'] == 'negative']['all_news'].fillna(''))
        if negative_text:
            words = negative_text.lower().split()
            word_freq = pd.Series(words).value_counts().head(20)
            word_freq.plot(kind='barh', ax=axes[0, 1], color='red', alpha=0.7)
            axes[0, 1].set_title('Top 20 Negative Words')
            axes[0, 1].set_xlabel('Frequency')
        
        # Word length distribution
        positive_lengths = self.df[self.df['sentiment'] == 'positive']['word_count']
        negative_lengths = self.df[self.df['sentiment'] == 'negative']['word_count']
        
        axes[1, 0].hist(positive_lengths, bins=20, alpha=0.7, color='green', label='Positive')
        axes[1, 0].hist(negative_lengths, bins=20, alpha=0.7, color='red', label='Negative')
        axes[1, 0].set_title('Word Count Distribution')
        axes[1, 0].set_xlabel('Word Count')
        axes[1, 0].set_ylabel('Frequency')
        axes[1, 0].legend()
        
        # Text length comparison
        sentiment_stats = self.df.groupby('sentiment').agg({
            'word_count': ['mean', 'std'],
            'total_text_length': ['mean', 'std']
        }).round(2)
        
        axes[1, 1].text(0.1, 0.8, f"Positive Sentiment:\nMean words: {sentiment_stats.loc['positive', ('word_count', 'mean')]}\nMean chars: {sentiment_stats.loc['positive', ('total_text_length', 'mean')]}", 
                       transform=axes[1, 1].transAxes, fontsize=12, bbox=dict(boxstyle="round,pad=0.3", facecolor="lightgreen"))
        axes[1, 1].text(0.1, 0.4, f"Negative Sentiment:\nMean words: {sentiment_stats.loc['negative', ('word_count', 'mean')]}\nMean chars: {sentiment_stats.loc['negative', ('total_text_length', 'mean')]}", 
                       transform=axes[1, 1].transAxes, fontsize=12, bbox=dict(boxstyle="round,pad=0.3", facecolor="lightcoral"))
        axes[1, 1].set_title('Text Statistics Summary')
        axes[1, 1].axis('off')
        
        plt.tight_layout()
        
        output_path = CHARTS_DIR / "word_frequency_alternative.png"
        plt.savefig(output_path, dpi=VIZ_CONFIG["dpi"], bbox_inches='tight')
        plt.close()
        
        logger.info(f"✅ Alternative chart saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def news_sentiment_correlation(self) -> str:
        """Correlación entre características de noticias y sentimiento"""
        logger.info("🔗 Creating news-sentiment correlation analysis...")
        
        fig, axes = plt.subplots(2, 2, figsize=(14, 10))
        fig.suptitle('News Features vs Sentiment Analysis', fontsize=16, fontweight='bold')
        
        # 1. News count vs sentiment
        sns.boxplot(data=self.df, x='sentiment', y='news_count', ax=axes[0, 0])
        axes[0, 0].set_title('News Count by Sentiment')
        
        # 2. Word count vs sentiment
        sns.violinplot(data=self.df, x='sentiment', y='word_count', ax=axes[0, 1])
        axes[0, 1].set_title('Word Count Distribution')
        
        # 3. Text length vs sentiment
        sns.scatterplot(data=self.df, x='total_text_length', y='Label', 
                       hue='sentiment', alpha=0.6, ax=axes[1, 0])
        axes[1, 0].set_title('Text Length vs Label')
        
        # 4. Correlation heatmap
        numeric_cols = ['Label', 'news_count', 'word_count', 'avg_news_length', 
                       'total_text_length', 'exclamation_count', 'question_count']
        
        # Filtrar columnas que existan
        existing_cols = [col for col in numeric_cols if col in self.df.columns]
        
        if existing_cols:
            corr_matrix = self.df[existing_cols].corr()
            sns.heatmap(corr_matrix, annot=True, fmt='.2f', cmap='coolwarm', 
                       center=0, ax=axes[1, 1])
            axes[1, 1].set_title('Feature Correlation Matrix')
        
        plt.tight_layout()
        
        output_path = CHARTS_DIR / "news_correlation.png"
        plt.savefig(output_path, dpi=VIZ_CONFIG["dpi"], bbox_inches='tight')
        plt.close()
        
        logger.info(f"✅ Chart saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def comprehensive_dashboard(self) -> str:
        """Crea un dashboard interactivo con Plotly"""
        logger.info("📊 Creating comprehensive dashboard...")
        
        # Crear subplots
        fig = make_subplots(
            rows=3, cols=2,
            subplot_titles=('Sentiment Over Time', 'Daily Sentiment Distribution',
                          'Monthly Sentiment Trend', 'Text Statistics by Sentiment',
                          'Sentiment Indicators', 'Key Metrics'),
            specs=[[{'type': 'scatter'}, {'type': 'bar'}],
                   [{'type': 'scatter'}, {'type': 'box'}],
                   [{'type': 'indicator'}, {'type': 'indicator'}]]
        )
        
        # 1. Sentiment over time
        for sentiment in self.df['sentiment'].unique():
            sentiment_data = self.df[self.df['sentiment'] == sentiment]
            daily_counts = sentiment_data.groupby('Date').size().reset_index(name='count')
            
            fig.add_trace(
                go.Scatter(x=daily_counts['Date'], y=daily_counts['count'],
                          name=sentiment, mode='lines+markers'),
                row=1, col=1
            )
        
        # 2. Daily distribution
        daily_dist = self.df.groupby(['Date', 'sentiment']).size().unstack(fill_value=0)
        for sentiment in daily_dist.columns:
            fig.add_trace(
                go.Bar(x=daily_dist.index, y=daily_dist[sentiment], name=sentiment),
                row=1, col=2
            )
        
        # 3. Monthly trend
        self.df['year_month'] = pd.to_datetime(self.df['Date']).dt.to_period('M')
        monthly_sentiment = self.df.groupby(['year_month', 'sentiment']).size().unstack(fill_value=0)
        
        for sentiment in monthly_sentiment.columns:
            fig.add_trace(
                go.Scatter(x=monthly_sentiment.index.astype(str), 
                          y=monthly_sentiment[sentiment],
                          name=sentiment, mode='lines+markers'),
                row=2, col=1
            )
        
        # 4. Text statistics
        for sentiment in self.df['sentiment'].unique():
            sentiment_data = self.df[self.df['sentiment'] == sentiment]
            fig.add_trace(
                go.Box(y=sentiment_data['word_count'], name=sentiment),
                row=2, col=2
            )
        
        # 5. Indicadores de sentimiento
        positive_pct = (self.df['sentiment'] == 'positive').mean() * 100
        fig.add_trace(
            go.Indicator(
                mode="gauge+number+delta",
                value=positive_pct,
                title={'text': "Positive Sentiment %"},
                domain={'x': [0, 1], 'y': [0, 1]},
                gauge={'axis': {'range': [0, 100]},
                      'bar': {'color': "green"},
                      'threshold': {'line': {'color': "red", 'width': 4},
                                  'thickness': 0.75, 'value': 50}}
            ),
            row=3, col=1
        )
        
        # 6. Métricas clave
        total_records = len(self.df)
        fig.add_trace(
            go.Indicator(
                mode="number+delta",
                value=total_records,
                title={'text': "Total Records"},
                domain={'x': [0, 1], 'y': [0, 1]}
            ),
            row=3, col=2
        )
        
        # Actualizar layout
        fig.update_layout(
            title="Dow Jones Sentiment Analysis Dashboard",
            showlegend=True,
            height=1000
        )
        
        # Guardar como HTML interactivo
        output_path = CHARTS_DIR / "interactive_dashboard.html"
        fig.write_html(str(output_path))
        
        logger.info(f"✅ Dashboard saved: {output_path}")
        self.charts_created.append(str(output_path))
        
        return str(output_path)
    
    def generate_all_visualizations(self) -> List[str]:
        """Genera todas las visualizaciones"""
        logger.info("🎨 Generating all visualizations...")
        
        # Cargar datos
        self.load_data()
        
        # Generar todas las gráficas
        charts = []
        
        try:
            charts.append(self.sentiment_distribution_plot())
            charts.append(self.temporal_sentiment_analysis())
            charts.append(self.word_frequency_cloud())
            charts.append(self.news_sentiment_correlation())
            charts.append(self.comprehensive_dashboard())
            
            logger.info(f"✅ All visualizations generated: {len(charts)} charts")
            
        except Exception as e:
            logger.error(f"❌ Error generating visualizations: {str(e)}")
            raise
        
        return charts
