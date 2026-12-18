package mk.ukim.finki.rnmp.diabetes;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;

import java.time.Duration;

public class AccuracyJob {

    public static final String PREDICTED_TOPIC = "health_data_predicted";
    public static final String LABELS_TOPIC = "health_data_labels";
    public static final String OUTPUT_TOPIC = "health_data_accuracy";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String bootstrap = arg(args, "--bootstrap", "localhost:9092");
        String offset = arg(args, "--offset", "latest");
        long windowSec = Long.parseLong(arg(args, "--window", "10"));

        System.out.printf("Starting: kafka=%s, offset=%s, window=%d s%n", bootstrap, offset, windowSec);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Prediction> predictions = env
                .fromSource(source(bootstrap, PREDICTED_TOPIC, offset), WatermarkStrategy.noWatermarks(), "predictions source")
                .map(AccuracyJob::parsePrediction)
                .returns(Prediction.class)
                .name("parse predictions");

        DataStream<Label> labels = env
                .fromSource(source(bootstrap, LABELS_TOPIC, offset), WatermarkStrategy.noWatermarks(), "labels source")
                .map(AccuracyJob::parseLabel)
                .returns(Label.class)
                .name("parse labels");

        DataStream<Outcome> outcomes = predictions
                .connect(labels)
                .keyBy(p -> p.id, l -> l.id)
                .process(new PredictionLabelJoin())
                .name("join prediction + label by id");

        DataStream<String> accuracy = outcomes
                .keyBy(o -> "all")
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(windowSec)))
                .process(new AccuracyWindow())
                .name("accuracy per window");

        accuracy.print("ACCURACY");
        accuracy.sinkTo(sink(bootstrap, OUTPUT_TOPIC)).name("accuracy -> Kafka");

        env.execute("Diabetes prediction accuracy - RNMP HW3");
    }

    static Prediction parsePrediction(String json) throws Exception {
        JsonNode node = MAPPER.readTree(json);
        Prediction p = new Prediction();
        p.id = node.get("id").asInt();
        p.prediction = node.get("prediction").asInt();
        p.probability = node.get("probability_diabetes").asDouble();
        return p;
    }

    static Label parseLabel(String json) throws Exception {
        JsonNode node = MAPPER.readTree(json);
        Label l = new Label();
        l.id = node.get("id").asInt();
        l.label = node.get("label").asInt();
        return l;
    }

    static KafkaSource<String> source(String bootstrap, String topic, String offset) {
        OffsetsInitializer start = offset.equalsIgnoreCase("earliest")
                ? OffsetsInitializer.earliest()
                : OffsetsInitializer.latest();

        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId("accuracy-job-" + topic)
                .setStartingOffsets(start)
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    static KafkaSink<String> sink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    static String arg(String[] args, String name, String dflt) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) return args[i + 1];
        }
        return dflt;
    }
}
