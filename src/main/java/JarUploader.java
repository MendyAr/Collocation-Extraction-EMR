import com.amazonaws.services.s3.model.PutObjectRequest;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import java.io.File;
import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.profile.ProfileCredentialsProvider;

public class JarUploader {

        public static String bucketName = "collocation-extraction-1582407";
        public static String jarPath = "s3://" + bucketName + "/jars/CollocationExtractionPipeline.jar";

        public static AWSCredentialsProvider credentialsProvider = new ProfileCredentialsProvider();
        public static AmazonS3 s3 = AmazonS3ClientBuilder.standard()
                        .withCredentials(credentialsProvider)
                        .withRegion("us-east-1")
                        .build();

        public static void main(String[] args) {
                // Upload Artifacts
                uploadFileToS3(bucketName, "jars/CollocationExtractionPipeline.jar",
                                "target/CollocationExtractionPipeline.jar");

        }

        public static void uploadFileToS3(String bucketName, String key, String filePath) {
                try {
                        File file = new File(filePath);
                        if (!file.exists()) {
                                System.err.println("File not found: " + filePath);
                                return;
                        }
                        System.out.println("Uploading " + filePath + " to s3://" + bucketName + "/" + key);
                        s3.putObject(new PutObjectRequest(bucketName, key, file));
                        System.out.println("Upload complete.");
                } catch (Exception e) {
                        System.err.println("Error uploading file: " + e.getMessage());
                        e.printStackTrace();
                        System.exit(1);
                }
        }
}