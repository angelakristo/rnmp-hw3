import pandas as pd
from sklearn.model_selection import train_test_split

df = pd.read_csv("data/diabetes_binary_health_indicators_BRFSS2015.csv")
df.insert(0, "id", range(1, len(df) + 1))

offline, online = train_test_split(
    df,
    test_size=0.2,
    stratify=df["Diabetes_binary"],
    random_state=42,
)

offline.to_csv("data/offline.csv", index=False)
online.to_csv("data/online.csv", index=False)

print("offline:", len(offline), "online:", len(online))
print(offline["Diabetes_binary"].value_counts(normalize=True).round(4))
print(online["Diabetes_binary"].value_counts(normalize=True).round(4))
