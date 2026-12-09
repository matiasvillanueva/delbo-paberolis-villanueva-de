"""Las mismas categorías de categories.py, como columnas de Spark."""

from pyspark.sql import Column
from pyspark.sql import functions as F

from src.gold.categories import (
    BREEZE,
    CALM,
    HEAVY,
    LIGHT,
    MODERATE,
    NO_PRECIPITATION,
    PRECIPITATION_LIGHT_MM,
    PRECIPITATION_MODERATE_MM,
    STRONG,
    WIND_BREEZE_KMH,
    WIND_STRONG_KMH,
)


def precipitation_category(millimeters: Column) -> Column:
    """Categoría de precipitación. Los cortes son los de precipitation_category."""
    return (
        F.when(millimeters.isNull(), F.lit(None))
        .when(millimeters <= 0, NO_PRECIPITATION)
        .when(millimeters < PRECIPITATION_LIGHT_MM, LIGHT)
        .when(millimeters < PRECIPITATION_MODERATE_MM, MODERATE)
        .otherwise(HEAVY)
    )


def wind_category(kilometers_per_hour: Column) -> Column:
    """Categoría de viento. Los cortes son los de wind_category."""
    return (
        F.when(kilometers_per_hour.isNull(), F.lit(None))
        .when(kilometers_per_hour < WIND_BREEZE_KMH, CALM)
        .when(kilometers_per_hour < WIND_STRONG_KMH, BREEZE)
        .otherwise(STRONG)
    )
