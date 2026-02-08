
import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

public class Step2_JoinFirstCount {

    public static class MapperClass extends Mapper<LongWritable, Text, DecadeKey, Text> {

        private DecadeKey decadeKey = new DecadeKey();
        private Text outputValue = new Text();

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] parts = line.split("\\t");
            if (parts.length < 3)
                return; // decade \t ngram \t count

            int decade = Integer.parseInt(parts[0]);
            String ngram = parts[1];
            String count = parts[2];

            String[] words = ngram.split(" ");

            if (words.length == 1) {
                // Unigram: w1
                // Key: Decade, w1, 0 (Uni)
                // Value: count
                decadeKey.set(decade, words[0], 0);
                outputValue.set(count);
                context.write(decadeKey, outputValue);
            } else if (words.length == 2) {
                // Bigram: w1 w2
                // Key: Decade, w1, 1 (Bigram) - Join on w1
                // Value: w2 : count
                decadeKey.set(decade, words[0], 1);
                outputValue.set(words[1] + ":" + count);
                context.write(decadeKey, outputValue);
            }
        }
    }

    public static class ReducerClass extends Reducer<DecadeKey, Text, Text, Text> {

        @Override
        public void reduce(DecadeKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            // Due to Secondary Sort:
            // Type 0 (Unigram) comes first.
            // All Type 1 (Bigrams) for the same Decade+w1 come after.

            long c1 = -1;
            boolean first = true;

            for (Text val : values) {
                if (first) {
                    if (key.getType() == 0) {
                        c1 = Long.parseLong(val.toString());
                        first = false;
                        continue;
                    } else {
                        // Missing Unigram Count OR Bigram came first (Should not happen if Sort is
                        // correct)
                        System.out.println("Missing Unigram Count OR Bigram came first");
                        return;
                    }
                }

                // Process Bigrams
                // Val format: w2:count
                String[] parts = val.toString().split(":");
                String w2 = parts[0];
                String c12 = parts[1];

                // Emit: "Decade" "w1 w2" \t c1:c12
                context.write(new Text(key.getDecade() + "\t" + key.getKey() + " " + w2), new Text(c1 + ":" + c12));
            }
        }
    }
}
