# РНМП – Домашна 3

Ангела Кристо, 246028

Задачата е да се истренира модел кој предвидува дали некој има дијабетес, и потоа тој модел да се користи
во реално време врз податоци што доаѓаат преку Kafka.

Податоците се од Kaggle: [Diabetes Health Indicators Dataset](https://www.kaggle.com/datasets/alexteboul/diabetes-health-indicators-dataset).
Ја користев датотеката `diabetes_binary_health_indicators_BRFSS2015.csv`, која има околу 253 илјади редови,
21 карактеристика и колона `Diabetes_binary` (0 = нема, 1 = има дијабетес).

## Што има во репото

- `split_data.py` - ги дели податоците на offline.csv и online.csv
- `transformations.py` - трансформациите (ги користат двете Spark апликации)
- `check_transformations.py` - мала скрипта со која проверував дали трансформациите работат
- `offline_training.py` - првата Spark апликација, го тренира и зачувува моделот
- `producer.py` - праќа податоци во Kafka
- `online_prediction.py` - втората Spark апликација, предвидува во реално време
- `reset_topics.sh` - ги брише и прави одново Kafka topic-ите
- `models/best_model/` - зачуваниот модел
- `flink-accuracy/` - Flink апликацијата за бонусот
- `docs/` - слики од MLflow и од терминалите

## Како да се пушти

Ми требаше Python 3.11, Java 17, Maven и Docker. Околината ја направив со uv:

```
uv venv --python 3.11
source .venv/bin/activate
uv pip install -r requirements.txt
```

PySpark е 3.5.3 (истата верзија што ја имав од втората домашна), а Flink е 2.3.0 како во првата.

## Поделба на податоците

Пред да ги поделам, на секој ред му додадов `id`, бидејќи подоцна за бонусот треба да се спојат
предвидувањата со вистинските вредности. Потоа ги поделив 80/20 со `train_test_split` и `stratify`,
за да остане ист процентот на болни во двете датотеки:

```
python split_data.py
```

Добив offline.csv со 202944 реда и online.csv со 50736 реда. Во двете има по 13.93% дијабетес.

## Offline дел

Трансформациите се во `transformations.py`, поделени на неколку функции:
- `cast_columns` ги претвора сите колони во double
- `rename_label` ја преименува `Diabetes_binary` во `label` (ако ја има, бидејќи во online делот ја нема)
- `assemble_features` ги спојува 21-те колони во еден вектор `features` со VectorAssembler
- `transform` ги вика трите по ред

Ги ставив во посебна датотека за да можам истото да го повикам и во online апликацијата.

Тренирањето е во `offline_training.py`:

```
python offline_training.py
```

Прво што забележав е дека класите се многу небалансирани, само околу 14% се со дијабетес. Затоа
додадов тежини на редовите (болните имаат тежина ~3.59, здравите ~0.58), инаку моделот скоро секогаш
би кажувал „здрав“. Од истата причина како метрика го користев F1 само за класата 1
(`fMeasureByLabel`), а не обичниот F1, кој и така би излегол висок.

Offline податоците ги поделив уште еднаш на train (80%) и test (20%). На train пробав три модели, секој
со неколку комбинации на хиперпараметри, и ги споредив со 3-fold cross validation (`CrossValidator`):

| Модел | Што пробав | Најдобро | CV F1 | Test F1 |
|---|---|---|---|---|
| Logistic Regression | regParam 0 / 0.01 / 0.1, elasticNetParam 0 / 0.5 | 0, 0 | 0.4445 | 0.4408 |
| Random Forest | numTrees 50 / 100, maxDepth 5 / 10 | 100, 10 | 0.4488 | 0.4471 |
| GBT | maxIter 20 / 50, maxDepth 3 / 5 | 50, 3 | 0.4405 | 0.4419 |

Најдобар излезе Random Forest со 100 дрва и длабочина 10. Го избрав според CV F1, а test го гледав само
за проверка. На test има accuracy 0.73, precision 0.32 и recall 0.76.

F1 од околу 0.45 не изгледа многу, но мислам дека е нормално за овие податоци, бидејќи се анкетни
одговори (да/не или скала од 1 до 13). Се гледа и тоа што сите три модели се многу блиски.
Моделот наоѓа 76% од болните, а тоа што има и доста лажни аларми (низок precision) е цената на тежините.
За нешто како скрининг мислам дека е подобро така отколку да се пропуштаат болни.

Моделот го зачував како PipelineModel во `models/best_model`, за во online делот да не мора да знам
кој тип на модел е.

### Бонус - MLflow

Сите експерименти се запишуваат во MLflow. Секој модел е еден run, а секоја комбинација на параметри е
под-run под него. Најдобриот модел е регистриран како `diabetes-classifier` (верзија 1). Користев локална
sqlite база, бидејќи Model Registry не работи без база. UI-то се отвора со:

```
mlflow ui --backend-store-uri sqlite:///mlflow.db --port 5001
```

(5001 наместо 5000, бидејќи на Mac 5000 е зафатена од AirPlay.)

![](docs/mlflow_runs.png)
![](docs/mlflow_run.png)
![](docs/mlflow_artifacts.png)

## Kafka

Kafka ја стартував со docker-compose од репото на предметот, исто како во првата домашна:

```
git clone https://github.com/stefanandonov/RNMP_homework1.git
cd RNMP_homework1
docker compose up -d --wait
```

Topic-ите ги правам со `./reset_topics.sh`:
- `health_data` - пациенти без класата
- `health_data_predicted` - пациенти со предвидувањето
- `health_data_labels` - id и вистинската класа (за бонусот)
- `health_data_accuracy` - тука Flink ја пишува точноста (за бонусот)

## Online дел

### Producer

`producer.py` го чита online.csv и ги праќа пациентите еден по еден како JSON (со `to_json` од pandas).
Колоната со класата не се праќа на `health_data`. За бонусот, истовремено праќа `id` и вистинската класа на
`health_data_labels`.

```
python producer.py --limit 500 --delay 0.05
```

`--limit` е колку пациенти да прати, а `--delay` е паузата меѓу нив. Без `--limit` ги праќа сите.

Забелешка: во условот пишува да се праќа offline.csv, но јас праќам online.csv, бидејќи моделот е веќе
трениран на offline.csv и нема смисла да предвидува на истите податоци.

![](docs/term3.png)

### Spark Structured Streaming

```
python online_prediction.py --offset earliest
```

Апликацијата го вчитува моделот на почетокот, чита од `health_data`, го парсира JSON-от, ги применува
истите трансформации од `transformations.py`, и на секој запис му додава `prediction` и
`probability_diabetes` (колку е сигурен моделот дека е 1). Тоа го праќа на `health_data_predicted`,
а во терминалот печати кратка табела.

Ако се избришат topic-ите, треба да се избрише и папката `checkpoints`, инаку Spark мисли дека веќе
ги обработил пораките.

![](docs/term2.png)

## Бонус - точност во реално време (Flink)

Ова го направив во Java со Flink, бидејќи првата домашна исто ја правев така. Апликацијата е во
`flink-accuracy/`:
- `AccuracyJob` чита од `health_data_predicted` и од `health_data_labels`
- `PredictionLabelJoin` ги спојува по `id`. Што и да дојде прво, се чува во state додека не дојде другото,
  а ако другото не дојде за 60 секунди, се брише.
- `AccuracyWindow` на секои 10 секунди пресметува точност за тој прозорец и вкупно од почеток
  (accuracy, precision, recall, F1) и тоа го праќа на `health_data_accuracy`

```
./flink-accuracy/run.sh --offset earliest
```

Кога пуштив 500 пациенти, го добив ова:

| Прозорец | Пациенти | Точност | Вкупно пациенти | Вкупна точност |
|---|---|---|---|---|
| 01:25:10 | 140 | 0.757 | 140 | 0.757 |
| 01:25:20 | 188 | 0.745 | 328 | 0.750 |
| 01:25:30 | 172 | 0.721 | 500 | 0.740 |

На крај: accuracy 0.74, precision 0.33, recall 0.78 и F1 0.46. Тоа е скоро исто како на test во offline
делот, што значи дека моделот работи исто и на нови податоци.

![](docs/term1.png)

## Редослед на пуштање

Јас вака го пуштав, во три терминали:

```
./reset_topics.sh
rm -rf checkpoints

./flink-accuracy/run.sh --offset earliest       # терминал 1
python online_prediction.py --offset earliest   # терминал 2
python producer.py --limit 500 --delay 0.05     # терминал 3
```

Flink и Spark се гасат со Ctrl + C.
