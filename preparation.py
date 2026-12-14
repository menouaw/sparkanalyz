import io
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, udf
from pyspark.sql.types import ArrayType, FloatType
from PIL import Image


def miniature(contenu):
    try:
        image = Image.open(io.BytesIO(contenu)).convert("L").resize((8, 8))
        return [float(p) / 255 for p in image.getdata()]
    except Exception:
        return None


miniature_udf = udf(miniature, ArrayType(FloatType()))


def creer_session():
    return SparkSession.builder.master("local[*]").config("spark.driver.memory", "4g").appName("Sparkanalyz").getOrCreate()


def preparer_images(spark):
    images = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.{jpg,JPG,jpeg,JPEG}")
        .load("data/Crack_Dataset")
    )
    images = images.withColumn("etiquette", regexp_extract("path", r"/([^/]+)/[^/]+$", 1))
    return images.withColumn("pixels", miniature_udf("content"))
