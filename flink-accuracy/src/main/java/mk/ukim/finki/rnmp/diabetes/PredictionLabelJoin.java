package mk.ukim.finki.rnmp.diabetes;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public class PredictionLabelJoin extends KeyedCoProcessFunction<Integer, Prediction, Label, Outcome> {

    private static final long TIMEOUT_MS = 60_000;

    private transient ValueState<Prediction> pendingPrediction;
    private transient ValueState<Label> pendingLabel;

    @Override
    public void open(OpenContext ctx) {
        pendingPrediction = getRuntimeContext().getState(
                new ValueStateDescriptor<>("pending-prediction", Prediction.class));
        pendingLabel = getRuntimeContext().getState(
                new ValueStateDescriptor<>("pending-label", Label.class));
    }

    @Override
    public void processElement1(Prediction p, Context ctx, Collector<Outcome> out) throws Exception {
        Label l = pendingLabel.value();
        if (l != null) {
            out.collect(new Outcome(p.id, p.prediction, l.label, p.probability));
            pendingLabel.clear();
        } else {
            pendingPrediction.update(p);
            ctx.timerService().registerProcessingTimeTimer(
                    ctx.timerService().currentProcessingTime() + TIMEOUT_MS);
        }
    }

    @Override
    public void processElement2(Label l, Context ctx, Collector<Outcome> out) throws Exception {
        Prediction p = pendingPrediction.value();
        if (p != null) {
            out.collect(new Outcome(p.id, p.prediction, l.label, p.probability));
            pendingPrediction.clear();
        } else {
            pendingLabel.update(l);
            ctx.timerService().registerProcessingTimeTimer(
                    ctx.timerService().currentProcessingTime() + TIMEOUT_MS);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Outcome> out) {
        pendingPrediction.clear();
        pendingLabel.clear();
    }
}
