
import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

public class Step3_CalcLLR {

    public static class MapperClass extends Mapper<LongWritable, Text, DecadeKey, Text> {

        private DecadeKey decadeKey = new DecadeKey();
        private Text outputValue = new Text(); // w1:c1:c12 OR count

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] parts = line.split("\\t");
            if (parts.length < 2)
                return;

            // Two Inputs:
            // 1. From Step 1: "Decade \t Ngram" \t Count (Unigrams only needed here for C2)
            // 2. From Step 2: "Decade \t w1 w2" \t c1:c12

            // Distinguish by checking column 2 format
            // Step 1: 3 columns. "1990" "house" "50"
            // Step 2: 3 columns. "1990" "house adams" "50:10"

            String decStr = parts[0];
            String ngram = parts[1];
            String val = parts[2];

            int decade = Integer.parseInt(decStr);

            if (val.contains(":")) {
                // From Step 2: Key was "Decade \t w1 w2"
                // 2gram is "w1 w2"
                // val is "c1:c12"
                // We need to join on w2.
                String[] words = ngram.split(" ");
                if (words.length < 2)
                    return;
                String w1 = words[0];
                String w2 = words[1];

                // Key: Decade, w2, 1 (Bigram/Partial)
                // Value: w1:c1:c12
                decadeKey.set(decade, w2, 1);
                outputValue.set(w1 + ":" + val);
                context.write(decadeKey, outputValue);

            } else {
                // From Step 1: Key was "Decade \t w"
                if (!ngram.contains(" ")) {
                    // Key: Decade, w2, 0 (Uni)
                    // Value: c2
                    decadeKey.set(decade, ngram, 0);
                    outputValue.set(val);
                    context.write(decadeKey, outputValue);
                }
            }
        }
    }

    public static class ReducerClass extends Reducer<DecadeKey, Text, Text, Text> {

        @Override
        public void reduce(DecadeKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            long c2 = -1;
            boolean first = true;

            // Get N for this decade from Config
            // Key: "N_1990"
            long N = context.getConfiguration().getLong("N_" + key.getDecade(), -1);

            if (N <= 0) {
                // Should hopefully not happen if counters worked
                System.out.println("No N found for decade " + key.getDecade());
                return;
            }

            for (Text val : values) {
                if (first) {
                    if (key.getType() == 0) {
                        c2 = Long.parseLong(val.toString());
                        first = false;
                        continue;
                    } else {
                        // No C2 found
                        System.out.println("No C2 found for decade " + key.getDecade());
                        return;
                    }
                }

                // Process Bigrams
                // Val: w1:c1:c12
                String[] parts = val.toString().split(":");
                String w1 = parts[0];
                long c1 = Long.parseLong(parts[1]);
                long c12 = Long.parseLong(parts[2]);

                double llr = calculateLLR(c1, c2, c12, N);

                // Emit: "Decade \t LLR" -> "w1 w2"
                context.write(new Text(key.getDecade() + "\t" + llr), new Text(w1 + " " + key.getKey()));
            }
        }

        private double calculateLLR(long c1, long c2, long c12, long N) {
            double P = (double) c2 / N;
            double P1 = (double) c12 / c1;
            double P2 = (double) (c2 - c12) / (N - c1);

            return logL(c12, c1, P) +
                    logL(c2 - c12, N - c1, P) -
                    logL(c12, c1, P1) -
                    logL(c2 - c12, N - c1, P2);
        }

        private double logL(double k, double n, double x) {
            if (x == 0 || x == 1)
                return 0;
            double term1 = (k == 0) ? 0 : k * Math.log(x);
            double term2 = (n - k == 0) ? 0 : (n - k) * Math.log(1 - x);
            return term1 + term2;
        }
    }
}
