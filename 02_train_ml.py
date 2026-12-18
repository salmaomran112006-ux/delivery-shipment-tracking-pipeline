from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import when
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder
    .appName("ShipmentML")
    .master("local[*]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("weight_kg", DoubleType(), True),
    StructField("delivery_hours", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("event_time", StringType(), True),
])

df = spark.read.option("header", True).schema(schema).csv("output/clean_shipments.csv")

ml_df = df.withColumn(
    "is_delayed",
    when(df.delivery_hours > 120.0, 1.0).otherwise(0.0)
)

city_indexer = StringIndexer(inputCol="city", outputCol="city_idx", handleInvalid="keep")
assembler = VectorAssembler(
    inputCols=["distance_km", "weight_kg", "city_idx"],
    outputCol="features"
)
rf = RandomForestClassifier(
    labelCol="is_delayed",
    featuresCol="features",
    numTrees=30,
    maxBins=64,
    seed=42
)

pipeline = Pipeline(stages=[city_indexer, assembler, rf])

train_df, test_df = ml_df.randomSplit([0.8, 0.2], seed=42)
model = pipeline.fit(train_df)
predictions = model.transform(test_df)

evaluator = MulticlassClassificationEvaluator(
    labelCol="is_delayed",
    predictionCol="prediction",
    metricName="accuracy"
)
accuracy = evaluator.evaluate(predictions)

print(f"\n--- Spark ML Model Accuracy: {accuracy:.4f} ---")
print("\n--- Sample Predictions ---")
predictions.select(
    "shipment_id", "city", "distance_km", "weight_kg", "is_delayed", "prediction"
).show(10)

spark.stop()