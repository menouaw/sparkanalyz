from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql.functions import udf

from preparation import creer_session, preparer_images

en_vecteur = udf(lambda pixels: Vectors.dense(pixels), VectorUDT())

spark = creer_session()
images = preparer_images(spark)

donnees = images.withColumn("features", en_vecteur("pixels")).select("path", "etiquette", "features").cache()
apprentissage, test = donnees.randomSplit([0.8, 0.2], seed=42)

indexeur = StringIndexer(inputCol="etiquette", outputCol="label")
regression = LogisticRegression(featuresCol="features", labelCol="label", maxIter=50)
pipeline = Pipeline(stages=[indexeur, regression])

modele = pipeline.fit(apprentissage)
predictions = modele.transform(test)

predictions.select("etiquette", "label", "prediction").show(10)

for metrique in ["accuracy", "f1"]:
    evaluateur = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName=metrique)
    print(metrique, ":", round(evaluateur.evaluate(predictions), 3))

modele.write().overwrite().save("modele")

spark.stop()
