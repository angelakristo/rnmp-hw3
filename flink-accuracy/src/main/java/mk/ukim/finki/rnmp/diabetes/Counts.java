package mk.ukim.finki.rnmp.diabetes;

public class Counts {
    public long tp;
    public long fp;
    public long tn;
    public long fn;

    public Counts() {}

    public void add(Outcome o) {
        if (o.predicted == 1 && o.actual == 1) tp++;
        else if (o.predicted == 1 && o.actual == 0) fp++;
        else if (o.predicted == 0 && o.actual == 0) tn++;
        else fn++;
    }

    public void merge(Counts other) {
        tp += other.tp;
        fp += other.fp;
        tn += other.tn;
        fn += other.fn;
    }

    public long total() {
        return tp + fp + tn + fn;
    }

    public double accuracy() {
        return total() == 0 ? 0.0 : (double) (tp + tn) / total();
    }

    public double precision() {
        return tp + fp == 0 ? 0.0 : (double) tp / (tp + fp);
    }

    public double recall() {
        return tp + fn == 0 ? 0.0 : (double) tp / (tp + fn);
    }

    public double f1() {
        double p = precision();
        double r = recall();
        return p + r == 0 ? 0.0 : 2 * p * r / (p + r);
    }
}
