import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.hadoop.io.compress.CompressionCodec;

import java.io.IOException;
import java.io.PrintStream;

public class NGramSampler {

    public static void main(String[] args) throws Exception {
        // Set Hebrew output encoding immediately
        System.setOut(new PrintStream(System.out, true, "UTF-8"));
        // MUST use s3a:// for the S3A connector to pick it up
        String eng1GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/1gram/data";
        String eng2GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/2gram/data";
        String heb1GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/data";
        String heb2GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/data";

        int limit = 1000; // Sample 1000 lines

        Configuration conf = new Configuration();

        // 1. Register the S3A FileSystem
        conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"); // Fallback for 's3' scheme

        // 2. Set Anonymous access (Since this is a public AWS dataset)
        conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider");

        // 3. Set LZO Codec (Required for block-level LZO compression)
        conf.set("io.compression.codecs", "com.hadoop.compression.lzo.LzoCodec");
        CompressionCodec codec = (CompressionCodec) ReflectionUtils.newInstance(
                conf.getClassByName("com.hadoop.compression.lzo.LzoCodec"), conf);

        for (String path : new String[] { eng1GramPath, eng2GramPath, heb1GramPath, heb2GramPath }) {
            Path filePath = new Path(path);

            Path outputPath = new Path("sample_corpus/" + filePath.getParent().getParent().getName()
                    + "-" + filePath.getParent().getName() + ".lzo");

            try (SequenceFile.Reader reader = new SequenceFile.Reader(conf, SequenceFile.Reader.file(filePath));
                    SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                            SequenceFile.Writer.file(outputPath),
                            SequenceFile.Writer.keyClass(reader.getKeyClass()),
                            SequenceFile.Writer.valueClass(reader.getValueClass()),
                            SequenceFile.Writer.compression(SequenceFile.CompressionType.BLOCK, codec))) {

                Writable key = (Writable) ReflectionUtils.newInstance(reader.getKeyClass(), conf);
                Writable value = (Writable) ReflectionUtils.newInstance(reader.getValueClass(), conf);

                System.out.println("Sampling " + limit + " lines from " + filePath + " to " + outputPath + "...");

                int count = 0;
                while (reader.next(key, value) && count < limit) {
                    writer.append(key, value);
                    count++;
                }
            } catch (IOException e) {
                System.err.println("Error reading SequenceFile: " + e.getMessage());
                e.printStackTrace();
            }
        }
    }
}