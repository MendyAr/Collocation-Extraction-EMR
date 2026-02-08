
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;

public class DecadeUtility {

    @SuppressWarnings("rawtypes")
    public static class DecadePartitioner extends Partitioner<DecadeKey, WritableComparable> {
        @Override
        public int getPartition(DecadeKey key, WritableComparable value, int numPartitions) {
            // Partition by Decade + Key (Ignore Type)
            int hash = 31 * key.getDecade() + key.getKey().hashCode();
            return Math.abs(hash) % numPartitions;
        }
    }

    public static class DecadeSortComparator extends WritableComparator {
        protected DecadeSortComparator() {
            super(DecadeKey.class, true);
        }

        // Uses DecadeKey.compareTo (includes type)
    }

    @SuppressWarnings("rawtypes")
    public static class DecadeGroupingComparator extends WritableComparator {
        protected DecadeGroupingComparator() {
            super(DecadeKey.class, true);
        }

        @Override
        public int compare(WritableComparable a, WritableComparable b) {
            DecadeKey k1 = (DecadeKey) a;
            DecadeKey k2 = (DecadeKey) b;

            // Compare only Decade and Key
            int cmp = Integer.compare(k1.getDecade(), k2.getDecade());
            if (cmp != 0)
                return cmp;

            return k1.getKey().compareTo(k2.getKey());
        }
    }
}
