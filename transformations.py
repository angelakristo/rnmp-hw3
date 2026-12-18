from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler

LABEL_COL = "Diabetes_binary"

FEATURE_COLS = [
    "HighBP", "HighChol", "CholCheck", "BMI", "Smoker", "Stroke",
    "HeartDiseaseorAttack", "PhysActivity", "Fruits", "Veggies",
    "HvyAlcoholConsump", "AnyHealthcare", "NoDocbcCost", "GenHlth",
    "MentHlth", "PhysHlth", "DiffWalk", "Sex", "Age", "Education", "Income",
]


def cast_columns(df):
    for c in FEATURE_COLS:
        df = df.withColumn(c, F.col(c).cast("double"))
    return df


def rename_label(df):
    if LABEL_COL in df.columns:
        df = df.withColumn("label", F.col(LABEL_COL).cast("double")).drop(LABEL_COL)
    return df


def assemble_features(df):
    assembler = VectorAssembler(
        inputCols=FEATURE_COLS,
        outputCol="features",
        handleInvalid="skip",
    )
    return assembler.transform(df)


def transform(df):
    df = cast_columns(df)
    df = rename_label(df)
    df = assemble_features(df)
    return df
