
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat; // Step 1 Input
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import java.util.Iterator;

public class CollocationExtractionPipeline {

  public static void main(String[] args) throws Exception {
    if (args.length != 4) {
      System.err.println("Usage: CollocationExtractionPipeline <input path> <stop words path> <output path>");
      System.exit(1);
    }

    // args[0] is the jar name
    String inputPath = args[1];
    String stopWordsPath = args[2];
    String outputPath = args[3];

    Configuration conf = new Configuration();
    conf.set("stopwords.path", stopWordsPath);

    // --- Job 1: Parse & Word Count ---
    // Input: Sequence Files (Google Ngrams)
    Job job1 = Job.getInstance(conf, "Step 1: Word Count (Decades)");
    job1.setJarByClass(Step1_WordCount.class);
    job1.setMapperClass(Step1_WordCount.MapperClass.class);
    job1.setCombinerClass(Step1_WordCount.CombinerClass.class);
    job1.setReducerClass(Step1_WordCount.ReducerClass.class);

    job1.setInputFormatClass(SequenceFileInputFormat.class); // Requirement
    job1.setOutputFormatClass(TextOutputFormat.class);

    job1.setMapOutputKeyClass(Text.class);
    job1.setMapOutputValueClass(LongWritable.class);
    job1.setOutputKeyClass(Text.class);
    job1.setOutputValueClass(LongWritable.class);

    Path intermediatePath = new Path("/tmp/collocation-extraction-" + System.currentTimeMillis());
    Path step1Output = new Path(intermediatePath, "step1");
    FileInputFormat.addInputPaths(job1, inputPath);
    FileOutputFormat.setOutputPath(job1, step1Output);

    if (!job1.waitForCompletion(true)) {
      System.out.println(">>> Completed Step 1: Word Count (Decades)");
      System.exit(1);
    }

    // Retrieve Decades N Counters
    Counters counters = job1.getCounters();
    CounterGroup decadeCounts = counters.getGroup("DecadeN");

    Configuration confNext = new Configuration();
    // Copy stopwords path
    confNext.set("stopwords.path", stopWordsPath);

    Iterator<Counter> it = decadeCounts.iterator();
    while (it.hasNext()) {
      Counter c = it.next();
      // Pass N_1990 = 12345 to next jobs
      confNext.setLong("N_" + c.getName(), c.getValue());
      System.out.println("Decade " + c.getName() + " N=" + c.getValue());
    }

    System.out.println(">>> Starting Step 2: Join First Count");
    // --- Job 2: Join First Count (Secondary Sort) ---
    Job job2 = Job.getInstance(confNext, "Step 2: Join First Count");
    job2.setJarByClass(Step2_JoinFirstCount.class);
    job2.setMapperClass(Step2_JoinFirstCount.MapperClass.class);
    job2.setReducerClass(Step2_JoinFirstCount.ReducerClass.class);

    // Secondary Sort Configuration
    job2.setPartitionerClass(DecadeUtility.DecadePartitioner.class);
    job2.setGroupingComparatorClass(DecadeUtility.DecadeGroupingComparator.class);
    job2.setSortComparatorClass(DecadeUtility.DecadeSortComparator.class);

    job2.setMapOutputKeyClass(DecadeKey.class);
    job2.setMapOutputValueClass(Text.class);
    job2.setOutputKeyClass(Text.class);
    job2.setOutputValueClass(Text.class);

    job2.setInputFormatClass(TextInputFormat.class); // Reading Step 1 Output (Text)

    Path step2Output = new Path(intermediatePath, "step2");
    FileInputFormat.addInputPath(job2, step1Output);
    FileOutputFormat.setOutputPath(job2, step2Output);

    if (!job2.waitForCompletion(true)) {
      System.out.println(">>> Completed Step 2: Join First Count");
      System.exit(1);
    }

    System.out.println(">>> Starting Step 3: Calculate LLR");
    // --- Job 3: Calculate LLR (Secondary Sort) ---
    Job job3 = Job.getInstance(confNext, "Step 3: Calculate LLR");
    job3.setJarByClass(Step3_CalcLLR.class);
    job3.setMapperClass(Step3_CalcLLR.MapperClass.class);
    job3.setReducerClass(Step3_CalcLLR.ReducerClass.class);

    // Secondary Sort Configuration (Same as Step 2)
    job3.setPartitionerClass(DecadeUtility.DecadePartitioner.class);
    job3.setGroupingComparatorClass(DecadeUtility.DecadeGroupingComparator.class);
    job3.setSortComparatorClass(DecadeUtility.DecadeSortComparator.class);

    job3.setMapOutputKeyClass(DecadeKey.class);
    job3.setMapOutputValueClass(Text.class);
    job3.setOutputKeyClass(Text.class);
    job3.setOutputValueClass(Text.class);

    job3.setInputFormatClass(TextInputFormat.class);

    Path step3Output = new Path(intermediatePath, "step3");
    // Consume Step 1 (for C2) and Step 2 (Joined data)
    FileInputFormat.addInputPath(job3, step1Output);
    FileInputFormat.addInputPath(job3, step2Output);
    FileOutputFormat.setOutputPath(job3, step3Output);

    if (!job3.waitForCompletion(true)) {
      System.out.println(">>> Completed Step 3: Calculate LLR");
      System.exit(1);
    }

    System.out.println(">>> Starting Step 4: Sort Results");
    // --- Job 4: Sort Results ---
    Job job4 = Job.getInstance(confNext, "Step 4: Sort Results");
    job4.setJarByClass(Step4_SortResult.class);
    job4.setMapperClass(Step4_SortResult.MapperClass.class);
    job4.setReducerClass(Step4_SortResult.ReducerClass.class);

    // Secondary Sort for Sorting (Decade ASC, LLR DESC)
    job4.setPartitionerClass(Step4_SortResult.SortPartitioner.class);
    job4.setGroupingComparatorClass(Step4_SortResult.SortGroupingComparator.class);

    job4.setMapOutputKeyClass(Step4_SortResult.DecadeLLRKey.class);
    job4.setMapOutputValueClass(Text.class);
    job4.setOutputKeyClass(Text.class);
    job4.setOutputValueClass(Text.class);

    job4.setInputFormatClass(TextInputFormat.class);

    Path finalOutput = new Path(outputPath + "/final");
    FileInputFormat.addInputPath(job4, step3Output);
    FileOutputFormat.setOutputPath(job4, finalOutput);

    if (!job4.waitForCompletion(true)) {
      System.out.println(">>> Completed Step 4: Sort Results");
      System.exit(1);
    }

    // Cleanup intermediate files
    try {
      FileSystem fs = intermediatePath.getFileSystem(conf);
      if (fs.exists(intermediatePath)) {
        fs.delete(intermediatePath, true);
        System.out.println("Cleaned up intermediate files at: " + intermediatePath);
      }
    } catch (Exception e) {
      System.err.println("Warning: Failed to cleanup intermediate files: " + e.getMessage());
    }

    System.out.println("Pipeline Finished. Output in: " + finalOutput);
    System.exit(0);
  }
}