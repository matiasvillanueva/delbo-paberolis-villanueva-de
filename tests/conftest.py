"""Permite importar los notebooks sin un cluster.

Cada notebook es un módulo Python. Al importarlo ejecuta `import pyspark`, que en Databricks
está instalado y en esta máquina no. Si pyspark no está, se registra un módulo vacío para
que pytest pueda cargar las funciones puras (ranking de orígenes, hora 2400, bandas de
clima, partición y tasa histórica) sin ejecutar Spark.
"""

import sys
import types


class _Flex:
    def __init__(self, *args, **kwargs):
        pass

    def __call__(self, *args, **kwargs):
        return _Flex()

    def __getattr__(self, name):
        return _Flex()


def _install_pyspark_stub() -> None:
    try:
        import pyspark  # noqa: F401
    except ImportError:
        pass
    else:
        return

    def flex_module(name: str) -> types.ModuleType:
        module = types.ModuleType(name)
        module.__getattr__ = lambda attr: _Flex  # type: ignore[method-assign]
        sys.modules[name] = module
        return module

    pyspark = flex_module("pyspark")
    sql = flex_module("pyspark.sql")
    functions = flex_module("pyspark.sql.functions")
    types_mod = flex_module("pyspark.sql.types")
    sql.functions = functions
    sql.types = types_mod
    sql.DataFrame = _Flex
    sql.SparkSession = _Flex
    sql.Column = _Flex
    sql.Window = _Flex
    functions.Column = _Flex
    pyspark.sql = sql
    for name in ("StringType", "StructField", "StructType"):
        setattr(types_mod, name, _Flex)


_install_pyspark_stub()
