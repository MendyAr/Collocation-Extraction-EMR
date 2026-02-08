
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

public class DecadeKey implements WritableComparable<DecadeKey> {

    private IntWritable decade;
    private Text key;
    private IntWritable type; // 0 for Unigram (Count), 1 for Bigram (Data)

    public DecadeKey() {
        this.decade = new IntWritable();
        this.key = new Text();
        this.type = new IntWritable();
    }

    public DecadeKey(int decade, String key, int type) {
        this.decade = new IntWritable(decade);
        this.key = new Text(key);
        this.type = new IntWritable(type);
    }

    public void set(int decade, String key, int type) {
        this.decade.set(decade);
        this.key.set(key);
        this.type.set(type);
    }

    public int getDecade() {
        return decade.get();
    }

    public String getKey() {
        return key.toString();
    }

    public int getType() {
        return type.get();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        decade.write(out);
        key.write(out);
        type.write(out);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        decade.readFields(in);
        key.readFields(in);
        type.readFields(in);
    }

    @Override
    public int compareTo(DecadeKey o) {
        // Sort by Decade ASC
        int cmp = decade.compareTo(o.decade);
        if (cmp != 0)
            return cmp;

        // Sort by Key ASC
        cmp = key.compareTo(o.key);
        if (cmp != 0)
            return cmp;

        // Sort by Type ASC (So type 0 comes before type 1)
        return type.compareTo(o.type);
    }

    @Override
    public String toString() {
        return decade + "," + key + "," + type;
    }

    @Override
    public int hashCode() {
        return decade.hashCode() * 163 + key.hashCode();
    }
}
