import mlflow
import mlflow.spark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from transformations import transform

MODEL_PATH = "models/best_model"
NUM_FOLDS = 3

mlflow.set_tracking_uri("sqlite:///mlflow.db")
mlflow.set_experiment("diabetes-classification")

spark = (
    SparkSession.builder
    .appName("diabetes-offline")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("data/offline.csv", header=True, inferSchema=True)
df = transform(df)

total = df.count()
positives = df.filter(F.col("label") == 1.0).count()
negatives = total - positives
pos_weight = total / (2.0 * positives)
neg_weight = total / (2.0 * negatives)

df = df.withColumn(
    "weight",
    F.when(F.col("label") == 1.0, pos_weight).otherwise(neg_weight),
)

train, test = df.randomSplit([0.8, 0.2], seed=42)
train.cache()
test.cache()

evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="fMeasureByLabel",
    metricLabel=1.0,
)

lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight", maxIter=50)
lr_grid = (
    ParamGridBuilder()
    .addGrid(lr.regParam, [0.0, 0.01, 0.1])
    .addGrid(lr.elasticNetParam, [0.0, 0.5])
    .build()
)

rf = RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="weight", seed=42)
rf_grid = (
    ParamGridBuilder()
    .addGrid(rf.numTrees, [50, 100])
    .addGrid(rf.maxDepth, [5, 10])
    .build()
)

gbt = GBTClassifier(featuresCol="features", labelCol="label", weightCol="weight", seed=42)
gbt_grid = (
    ParamGridBuilder()
    .addGrid(gbt.maxIter, [20, 50])
    .addGrid(gbt.maxDepth, [3, 5])
    .build()
)

candidates = [
    ("LogisticRegression", lr, lr_grid),
    ("RandomForest", rf, rf_grid),
    ("GBT", gbt, gbt_grid),
]

results = []

for name, model, grid in candidates:
    print(f"\n=== {name}: {len(grid)} combinations x {NUM_FOLDS} folds ===")

    with mlflow.start_run(run_name=name) as run:
        mlflow.set_tag("model_type", name)
        mlflow.log_param("num_folds", NUM_FOLDS)
        mlflow.log_param("pos_weight", round(pos_weight, 4))
        mlflow.log_param("neg_weight", round(neg_weight, 4))

        cv = CrossValidator(
            estimator=model,
            estimatorParamMaps=grid,
            evaluator=evaluator,
            numFolds=NUM_FOLDS,
            seed=42,
            parallelism=2,
        )
        cv_model = cv.fit(train)

        for i, (params, metric) in enumerate(zip(grid, cv_model.avgMetrics), start=1):
            readable = {p.name: v for p, v in params.items()}
            print(f"  {readable} -> CV F1 = {metric:.4f}")
            with mlflow.start_run(run_name=f"{name}-{i}", nested=True):
                mlflow.set_tag("model_type", name)
                mlflow.log_params(readable)
                mlflow.log_metric("cv_f1", metric)

        best_cv_f1 = max(cv_model.avgMetrics)
        best_params = {p.name: v for p, v in grid[cv_model.avgMetrics.index(best_cv_f1)].items()}
        test_f1 = evaluator.evaluate(cv_model.bestModel.transform(test))
        print(f"  BEST CV F1 = {best_cv_f1:.4f} | TEST F1 = {test_f1:.4f}")

        mlflow.log_params(best_params)
        mlflow.log_metric("cv_f1", best_cv_f1)
        mlflow.log_metric("test_f1", test_f1)

        results.append({
            "name": name,
            "model": cv_model.bestModel,
            "params": best_params,
            "cv_f1": best_cv_f1,
            "test_f1": test_f1,
            "run_id": run.info.run_id,
        })

winner = max(results, key=lambda r: r["cv_f1"])

predictions = winner["model"].transform(test)
metrics = {
    "accuracy": MulticlassClassificationEvaluator(metricName="accuracy").evaluate(predictions),
    "precision_1": MulticlassClassificationEvaluator(metricName="precisionByLabel", metricLabel=1.0).evaluate(predictions),
    "recall_1": MulticlassClassificationEvaluator(metricName="recallByLabel", metricLabel=1.0).evaluate(predictions),
    "f1_1": winner["test_f1"],
}

print("\n=== WINNER ===")
print(f"  model:  {winner['name']}")
print(f"  params: {winner['params']}")
print(f"  CV F1:  {winner['cv_f1']:.4f}")
for k, v in metrics.items():
    print(f"  test {k}: {v:.4f}")

best_pipeline = PipelineModel(stages=[winner["model"]])
best_pipeline.write().overwrite().save(MODEL_PATH)
print(f"\nSaved to {MODEL_PATH}")

with mlflow.start_run(run_id=winner["run_id"]):
    mlflow.set_tag("winner", "true")
    for k, v in metrics.items():
        mlflow.log_metric(f"test_{k}", v)
    mlflow.spark.log_model(
        best_pipeline,
        artifact_path="model",
        registered_model_name="diabetes-classifier",
    )
print("Registered in MLflow as 'diabetes-classifier'")

spark.stop()
