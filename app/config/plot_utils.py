"""
Módulo utilitario para estandarizar estilos y configuración de gráficas
en el pipeline ETL de análisis de sentimiento Dow Jones.
"""

import matplotlib.pyplot as plt
import seaborn as sns
from pathlib import Path
import logging

# Configuración global de estilos
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("viridis")

# Configuración de logging
logger = logging.getLogger(__name__)

def init_chart(figsize=(10, 6), dpi=100):
    """
    Inicializa figura con tamaño y estilo predefinido.
    
    Args:
        figsize (tuple): Tamaño de la figura (ancho, alto)
        dpi (int): Resolución de la figura
    """
    plt.figure(figsize=figsize, dpi=dpi)
    plt.grid(True, alpha=0.3)

def save_chart(output_dir, filename, dpi=300, bbox_inches='tight'):
    """
    Guarda la figura en alta resolución.
    
    Args:
        output_dir (str): Directorio de salida
        filename (str): Nombre del archivo (sin extensión)
        dpi (int): Resolución de guardado
        bbox_inches (str): Configuración de recorte
    """
    try:
        # Crear directorio si no existe
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        
        # Guardar figura
        file_path = output_path / f"{filename}.png"
        plt.savefig(file_path, dpi=dpi, bbox_inches=bbox_inches)
        plt.close()  # Liberar memoria
        
        logger.info(f"✅ Gráfica guardada: {file_path}")
        return str(file_path)
        
    except Exception as e:
        logger.error(f"❌ Error guardando gráfica {filename}: {e}")
        plt.close()  # Asegurar limpieza de memoria
        return None

def set_chart_style(title, xlabel, ylabel, title_size=16, label_size=12):
    """
    Aplica estilo estándar a la gráfica actual.
    
    Args:
        title (str): Título de la gráfica
        xlabel (str): Etiqueta del eje X
        ylabel (str): Etiqueta del eje Y
        title_size (int): Tamaño del título
        label_size (int): Tamaño de las etiquetas
    """
    plt.title(title, fontsize=title_size, fontweight='bold')
    plt.xlabel(xlabel, fontsize=label_size)
    plt.ylabel(ylabel, fontsize=label_size)
    plt.tight_layout()

def add_value_labels(bars, values, format_func=None):
    """
    Añade etiquetas de valores a las barras.
    
    Args:
        bars: Objeto de barras de matplotlib
        values: Lista de valores a mostrar
        format_func: Función para formatear valores (opcional)
    """
    if format_func is None:
        format_func = lambda x: f"{x:,}"
    
    for bar, value in zip(bars, values):
        height = bar.get_height()
        plt.text(bar.get_x() + bar.get_width()/2., height + height*0.01,
                format_func(value), ha='center', va='bottom', fontweight='bold')

def add_percentage_labels(bars, values, total):
    """
    Añade etiquetas de porcentaje a las barras.
    
    Args:
        bars: Objeto de barras de matplotlib
        values: Lista de valores
        total: Valor total para calcular porcentajes
    """
    for bar, value in zip(bars, values):
        height = bar.get_height()
        percentage = (value / total) * 100
        plt.text(bar.get_x() + bar.get_width()/2., height/2,
                f"{percentage:.1f}%", ha='center', va='center', 
                color='white', fontweight='bold', fontsize=12)

# Configuración de colores estándar
COLORS = {
    'primary': '#2E86AB',
    'secondary': '#A23B72', 
    'success': '#F18F01',
    'danger': '#C73E1D',
    'warning': '#F4E285',
    'info': '#6A994E',
    'light': '#F2F2F2',
    'dark': '#2D3436'
}

# Paleta de colores para sentimientos
SENTIMENT_COLORS = {
    'positive': '#2E8B57',  # Verde
    'negative': '#DC143C',  # Rojo
    'neutral': '#4682B4'    # Azul
}

# Paleta de colores para clases
CLASS_COLORS = ['#d62728', '#2ca02c', '#ff7f0e']  # Rojo, Verde, Naranja

