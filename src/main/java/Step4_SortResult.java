
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

public class Step4_SortResult {

    // Custom Key for Sorting: Decade ASC, LLR DESC
    public static class DecadeLLRKey implements WritableComparable<DecadeLLRKey> {
        private IntWritable decade = new IntWritable();
        private DoubleWritable llr = new DoubleWritable();

        public void set(int d, double l) {
            decade.set(d);
            llr.set(l);
        }

        public int getDecade() {
            return decade.get();
        }

        @Override
        public void write(DataOutput out) throws IOException {
            decade.write(out);
            llr.write(out);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            decade.readFields(in);
            llr.readFields(in);
        }

        @Override
        public int compareTo(DecadeLLRKey o) {
            int cmp = decade.compareTo(o.decade);
            if (cmp != 0)
                return cmp;
            // Descending LLR
            return -1 * llr.compareTo(o.llr);
        }
    }

    public static class SortPartitioner extends Partitioner<DecadeLLRKey, Text> {
        @Override
        public int getPartition(DecadeLLRKey key, Text value, int numPartitions) {
            return Math.abs(key.decade.hashCode()) % numPartitions;
        }
    }

    public static class SortGroupingComparator extends WritableComparator {
        protected SortGroupingComparator() {
            super(DecadeLLRKey.class, true);
        }

        @SuppressWarnings("rawtypes")
        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            DecadeLLRKey k1 = (DecadeLLRKey) a;
            DecadeLLRKey k2 = (DecadeLLRKey) b;
            return k1.decade.compareTo(k2.decade);
        }
    }

    public static class MapperClass extends Mapper<LongWritable, Text, DecadeLLRKey, Text> {
        private DecadeLLRKey outputKey = new DecadeLLRKey();

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // Input: Decade \t LLR \t w1 w2
            String[] parts = value.toString().split("\\t");
            if (parts.length < 3)
                return;

            int decade = Integer.parseInt(parts[0]);
            double llr = Double.parseDouble(parts[1]);
            String bigram = parts[2];

            outputKey.set(decade, llr);
            context.write(outputKey, new Text(bigram));
        }
    }

    public static class ReducerClass extends Reducer<DecadeLLRKey, Text, Text, Text> {
        @Override
        public void reduce(DecadeLLRKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {

            int count = 0;
            // Since sorted by LLR Desc, just take top 100
            for (Text val : values) {
                if (count >= 100) {
                    break;
                }
                // Output: Decade; Bigram; LLR
                context.write(new Text(String.valueOf(key.getDecade())),
                        new Text(val.toString() + "\t" + key.llr.get()));
                count++;
            }
        }
    }
}
