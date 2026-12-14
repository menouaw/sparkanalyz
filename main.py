import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract

spark = SparkSession.builder.master("local[*]").appName("LectureImages").getOrCreate()

images = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.{jpg,JPG,jpeg,JPEG}")
    .load("data/Crack_Dataset")
)

images = images.withColumn("etiquette", regexp_extract("path", r"/([^/]+)/[^/]+$", 1))

images.printSchema()
print("Nombre d'images :", images.count())
images.select("path", "etiquette").show(5, truncate=False)
images.groupBy("etiquette").count().orderBy("etiquette").show()

spark.stop()
