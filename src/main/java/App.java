import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.profile.ProfileCredentialsProvider;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.ec2.AmazonEC2;
import com.amazonaws.services.ec2.AmazonEC2ClientBuilder;
import com.amazonaws.services.ec2.model.InstanceType;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.*;

public class App {

        public static AWSCredentialsProvider credentialsProvider;

        public static AmazonS3 s3;

        public static AmazonEC2 ec2;

        public static AmazonElasticMapReduce emr;

        public static int numberOfInstances = 9;

        public static String className = "CollocationExtractionPipeline";
        public static String bucketName = "collocation-extraction-1582407";
        public static String jarPath = "s3://" + bucketName + "/jars/" + className + ".jar";
        public static String logUri = "s3://" + bucketName + "/logs/";

        public static String eng1GramTestPath = "s3://" + bucketName + "/test/test_chunk1gram";
        public static String eng2GramTestPath = "s3://" + bucketName + "/test/test_chunk2gram";
        public static String engInputTestPath = eng1GramTestPath + "," + eng2GramTestPath;

        public static String eng1GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/1gram/data";
        public static String eng2GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-gb-all/2gram/data";
        public static String engInputPath = eng1GramPath + "," + eng2GramPath;

        public static String heb1GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/1gram/data";
        public static String heb2GramPath = "s3://datasets.elasticmapreduce/ngrams/books/20090715/heb-all/2gram/data";
        public static String hebInputPath = heb1GramPath + "," + heb2GramPath;

        public static String engStopWordsPath = "s3://" + bucketName + "/input/stopwords/eng-stopwords.txt";
        public static String hebStopWordsPath = "s3://" + bucketName + "/input/stopwords/heb-stopwords.txt";

        public static String engOutputPath = "s3://" + bucketName + "/output/eng2step";
        public static String hebOutputPath = "s3://" + bucketName + "/output/heb2step";

        public static void main(String[] args) {
                credentialsProvider = new ProfileCredentialsProvider();
                System.out.println("[INFO] Connecting to aws");

                ec2 = AmazonEC2ClientBuilder.standard()
                                .withCredentials(credentialsProvider)
                                .withRegion("us-east-1")
                                .build();

                s3 = AmazonS3ClientBuilder.standard()
                                .withCredentials(credentialsProvider)
                                .withRegion("us-east-1")
                                .build();

                emr = AmazonElasticMapReduceClientBuilder.standard()
                                .withCredentials(credentialsProvider)
                                .withRegion("us-east-1")
                                .build();

                System.out.println("list cluster");
                System.out.println(emr.listClusters());

                // Step 1 eng corpus
                HadoopJarStepConfig engCorpusStep = new HadoopJarStepConfig()
                                .withJar(jarPath)
                                .withMainClass(className)
                                .withArgs(engInputPath,
                                                engStopWordsPath,
                                                engOutputPath);

                StepConfig engCorpusStepConfig = new StepConfig()
                                .withName("eng corpus")
                                .withHadoopJarStep(engCorpusStep)
                                .withActionOnFailure("TERMINATE_JOB_FLOW");

                // Step 2 heb corpus
                HadoopJarStepConfig hebCorpusStep = new HadoopJarStepConfig()
                                .withJar(jarPath)
                                .withMainClass(className)
                                .withArgs(hebInputPath,
                                                hebStopWordsPath,
                                                hebOutputPath);

                StepConfig hebCorpusStepConfig = new StepConfig()
                                .withName("heb corpus")
                                .withHadoopJarStep(hebCorpusStep)
                                .withActionOnFailure("TERMINATE_JOB_FLOW");

                // Job flow
                JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                                .withInstanceCount(numberOfInstances)
                                .withMasterInstanceType(InstanceType.M4Large.toString())
                                .withSlaveInstanceType(InstanceType.M4Large.toString())
                                .withHadoopVersion("3.3.4")
                                .withEc2KeyName("vockey")
                                .withKeepJobFlowAliveWhenNoSteps(false)
                                .withPlacement(new PlacementType("us-east-1a"));

                System.out.println("Set steps");
                RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                                .withName("Collocation Extraction")
                                .withInstances(instances)
                                .withSteps(engCorpusStepConfig, hebCorpusStepConfig)
                                .withLogUri(logUri)
                                .withServiceRole("EMR_DefaultRole")
                                .withJobFlowRole("EMR_EC2_DefaultRole")
                                .withReleaseLabel("emr-5.11.0");

                RunJobFlowResult runJobFlowResult = emr.runJobFlow(runFlowRequest);
                String jobFlowId = runJobFlowResult.getJobFlowId();
                System.out.println("Ran job flow with id: " + jobFlowId);
        }

}