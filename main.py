from pyspark.sql.functions import col

from preparation import creer_session, preparer_images

spark = creer_session()
images = preparer_images(spark)

images.printSchema()
print("Nombre d'images :", images.count())
images.select("path", "etiquette").show(5, truncate=False)
print("Images illisibles :", images.filter(col("pixels").isNull()).count())
images.select("etiquette", "pixels").show(3, truncate=60)
images.groupBy("etiquette").count().orderBy("etiquette").show()

spark.stop()
