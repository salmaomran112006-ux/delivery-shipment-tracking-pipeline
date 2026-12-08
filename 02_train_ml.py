from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import when

spark = SparkSession.builder.appName("ShipmentML").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1) قراءة البيانات النظيفة الناتجة من مرحلة Spark SQL
df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("output/clean_shipments.csv")
)

# 2) إنشاء عمود الهدف is_delayed (1 = متأخرة، 0 = في الموعد)
ml_df = df.withColumn(
    "is_delayed",
    when(df.delivery_hours > 18.0, 1.0).otherwise(0.0)
)

# 3) بناء Pipeline بسيط في Spark ML
city_indexer = StringIndexer(inputCol="city", outputCol="city_idx", handleInvalid="keep")
assembler = VectorAssembler(
    inputCols=["distance_km", "weight_kg", "city_idx"],
    outputCol="features"
)
rf = RandomForestClassifier(
    labelCol="is_delayed",
    featuresCol="features",
    numTrees=30,
    seed=42
)

pipeline = Pipeline(stages=[city_indexer, assembler, rf])

# 4) تقسيم البيانات وتدريب النموذج
train_df, test_df = ml_df.randomSplit([0.8, 0.2], seed=42)
model = pipeline.fit(train_df)
predictions = model.transform(test_df)

# 5) تقييم النموذج وعرض النتائج
evaluator = MulticlassClassificationEvaluator(
    labelCol="is_delayed",
    predictionCol="prediction",
    metricName="accuracy"
)
accuracy = evaluator.evaluate(predictions)

print(f"\n--- دقة نموذج Spark ML (Accuracy): {accuracy:.4f} ---")
print("\n--- عينة من التنبؤات ---")
predictions.select(
    "shipment_id", "city", "distance_km", "weight_kg", "is_delayed", "prediction"
).show(10)

spark.stop()