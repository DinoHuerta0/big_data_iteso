import sys, glob, os

SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
_spark_python = os.path.join(SPARK_HOME, "python")
if _spark_python not in sys.path:
    sys.path.insert(0, _spark_python)
    sys.path.extend(glob.glob(os.path.join(_spark_python, "lib", "py4j-*.zip")))

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    StringType, IntegerType, LongType, ShortType,
    DoubleType, FloatType, BooleanType,
    DateType, TimestampType, BinaryType,
)
from pyspark.sql.functions import count, when, isnull


class SparkUtils:

    types_dict = {
        "StringType": StringType(),
        "IntegerType": IntegerType(),
        "LongType": LongType(),
        "ShortType": ShortType(),
        "DoubleType": DoubleType(),
        "FloatType": FloatType(),
        "BooleanType": BooleanType(),
        "DateType": DateType(),
        "TimestampType": TimestampType(),
        "BinaryType": BinaryType(),
        
        "string": StringType(),
        "int": IntegerType(),
        "long": LongType(),
        "short": ShortType(),
        "double": DoubleType(),
        "float": FloatType(),
        "boolean": BooleanType(),
        "date": DateType(),
        "timestamp": TimestampType(),
        "binary": BinaryType(),
        
        "array_int": ArrayType(IntegerType()),
        "array_string": ArrayType(StringType()),
    }

    def __init__(self, app_name, master_url=None, spark_jars=None, spark_packages=None):
        spark_builder = (
            SparkSession.builder
            .appName(app_name))

        if master_url is not None:
            spark_builder = spark_builder.master(master_url)

        if spark_jars is not None:
            spark_builder = spark_builder.config("spark.jars", spark_jars)

        if spark_packages is not None:
            spark_builder = spark_builder.config("spark.jars.packages", spark_packages)

        self._spark = spark_builder.getOrCreate()
        self._spark.conf.set("spark.sql.shuffle.partitions", "5")

    @property
    def spark(self):
        return self._spark

    @staticmethod
    def generate_schema(columns_info) -> StructType:
        """
        Generates a StructType from a list of tuples.

        Args:
            columns_info: list of tuples (column_name, type_name) or, for nested
                structs, (column_name, "struct", [sub-field tuples]).

        Returns:
            StructType with the corresponding StructField objects.
        """
        struct_fields = []
        for column_info in columns_info:
            col_name = column_info[0]
            col_type = column_info[1]

            if col_type == "struct":
                # Expect a third element with the sub-field definitions
                if len(column_info) < 3 or not isinstance(column_info[2], list):
                    raise ValueError(
                        f"Column '{col_name}' is declared as 'struct' but "
                        f"no sub-fields list was provided as the third element."
                    )
                # Recurse to build the nested StructType
                nested_schema = SparkUtils.generate_schema(column_info[2])
                struct_field = StructField(col_name, nested_schema, True)

            elif col_type not in SparkUtils.types_dict:
                raise ValueError(f"Unsupported data type: '{col_type}' for column '{col_name}'")

            else:
                struct_field = StructField(col_name, SparkUtils.types_dict[col_type], True)

            struct_fields.append(struct_field)

        return StructType(struct_fields)

    @staticmethod
    def count_nulls(df):
        """
        Returns a one-row DataFrame with the number of nulls in each column.
        """
        return df.select([count(when(isnull(c), c)).alias(c) for c in df.columns])