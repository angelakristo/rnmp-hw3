package mk.ukim.finki.rnmp.diabetes;

public class Outcome {
    public int id;
    public int predicted;
    public int actual;
    public double probability;

    public Outcome() {}

    public Outcome(int id, int predicted, int actual, double probability) {
        this.id = id;
        this.predicted = predicted;
        this.actual = actual;
        this.probability = probability;
    }
}
