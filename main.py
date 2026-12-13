import os
import sys

# --- Configuration Windows (avant de lancer Spark) ---
# Spark utilise le meme Python que ce script pour ses processus de travail.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
# Hadoop a besoin de winutils.exe et hadoop.dll sous Windows (dossier C:\hadoop\bin).
os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession

# Session Spark en local, avec tous les coeurs de la machine.
spark = SparkSession.builder.master("local[*]").appName("LectureImages").getOrCreate()

# Lecture par lots des images : une ligne par fichier (path, modificationTime, length, content).
images = (
    spark.read.format("binaryFile")
    .option("recursiveFileLookup", "true")  # parcourt les sous-dossiers (classes)
    .option("pathGlobFilter", "*.{jpg,JPG,jpeg,JPEG}")  # garde uniquement les JPEG
    .load("data/Crack_Dataset")
)

images.printSchema()
print("Nombre d'images :", images.count())
images.select("path", "length").show(5, truncate=False)

spark.stop()
