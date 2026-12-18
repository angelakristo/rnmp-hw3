package mk.ukim.finki.rnmp.diabetes;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

public class AccuracyWindow extends ProcessWindowFunction<Outcome, String, String, TimeWindow> {

    private static final DateTimeFormatter FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    private final ValueStateDescriptor<Counts> totalDescriptor =
            new ValueStateDescriptor<>("total-counts", Counts.class);

    @Override
    public void process(String key, Context ctx, Iterable<Outcome> outcomes, Collector<String> out) throws Exception {
        Counts window = new Counts();
        for (Outcome o : outcomes) {
            window.add(o);
        }

        ValueState<Counts> totalState = ctx.globalState().getState(totalDescriptor);
        Counts total = totalState.value();
        if (total == null) {
            total = new Counts();
        }
        total.merge(window);
        totalState.update(total);

        out.collect(String.format(Locale.ROOT,
                "{\"window_end\":\"%s\",\"window_count\":%d,\"window_accuracy\":%.4f,"
                        + "\"total_count\":%d,\"total_accuracy\":%.4f,"
                        + "\"total_precision\":%.4f,\"total_recall\":%.4f,\"total_f1\":%.4f,"
                        + "\"tp\":%d,\"fp\":%d,\"tn\":%d,\"fn\":%d}",
                FMT.format(Instant.ofEpochMilli(ctx.window().getEnd())),
                window.total(), window.accuracy(),
                total.total(), total.accuracy(),
                total.precision(), total.recall(), total.f1(),
                total.tp, total.fp, total.tn, total.fn));
    }
}
