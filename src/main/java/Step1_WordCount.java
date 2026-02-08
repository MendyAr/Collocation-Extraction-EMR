
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.BufferedReader;
import java.io.InputStreamReader;

public class Step1_WordCount {

    private static Set<String> stopWords = new HashSet<>();

    public static class MapperClass extends Mapper<LongWritable, Text, Text, LongWritable> {

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            Configuration conf = context.getConfiguration();
            String stopWordsPath = conf.get("stopwords.path");

            if (stopWordsPath != null) {
                try {
                    Path path = new Path(stopWordsPath);
                    FileSystem fs = path.getFileSystem(conf);
                    BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(path)));
                    String word;
                    while ((word = br.readLine()) != null) {
                        stopWords.add(word.trim().toLowerCase());
                    }
                    br.close();
                } catch (Exception e) {
                    System.err.println("Could not load stopwords: " + e.getMessage());
                }
            }
        }

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] parts = line.split("\\t");

            if (parts.length < 3)
                return;

            String ngram = parts[0].toLowerCase().trim();
            String yearStr = parts[1];
            String countStr = parts[2];

            int year;
            long count;
            try {
                year = Integer.parseInt(yearStr);
                count = Long.parseLong(countStr);
            } catch (NumberFormatException e) {
                return;
            }

            String[] words = ngram.split("\\s+");
            if (words.length > 2)
                return;

            for (String w : words) {
                String cleanW = w.replaceAll("[^a-zA-Z\u0590-\u05FF]", "");
                if (stopWords.contains(cleanW) || cleanW.length() == 0)
                    return;
            }

            int decade = (year / 10) * 10;

            // Emit: "Decade \t Ngram" -> Count
            context.write(new Text(decade + "\t" + ngram), new LongWritable(count));
        }
    }

    public static class ReducerClass extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            context.write(key, new LongWritable(sum));

            String k = key.toString();
            String[] parts = k.split("\t");
            if (parts.length >= 2) {
                String ngram = parts[1];
                String decade = parts[0];
                if (!ngram.contains(" ")) {
                    // Unigram: Add to Decade Counter
                    context.getCounter("DecadeN", decade).increment(sum);
                }
            }
        }
    }

    public static class CombinerClass extends Reducer<Text, LongWritable, Text, LongWritable> {
        @Override
        public void reduce(Text key, Iterable<LongWritable> values, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable value : values) {
                sum += value.get();
            }
            context.write(key, new LongWritable(sum));
        }
    }
}
