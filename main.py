import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[*]").appName("LectureImages").getOrCreate()

images = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.{jpg,JPG,jpeg,JPEG}")
    .load("data/Crack_Dataset")
)

images.printSchema()
print("Nombre d'images :", images.count())
images.select("path", "length").show(5, truncate=False)

spark.stop()
