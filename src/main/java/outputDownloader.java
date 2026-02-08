import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.profile.ProfileCredentialsProvider;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectInputStream;
import com.amazonaws.services.s3.model.S3ObjectSummary;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;

public class outputDownloader {

    public static String bucketName = "collocation-extraction-1582407";
    public static String prefix = "output/";

    public static AWSCredentialsProvider credentialsProvider = new ProfileCredentialsProvider();
    public static AmazonS3 s3 = AmazonS3ClientBuilder.standard()
            .withCredentials(credentialsProvider)
            .withRegion("us-east-1")
            .build();

    public static void main(String[] args) {
        System.out.println("Downloading output from s3://" + bucketName + "/" + prefix);
        downloadDirectory(bucketName, prefix);
        System.out.println("Download complete.");
    }

    public static void downloadDirectory(String bucketName, String keyPrefix) {
        ListObjectsV2Request req = new ListObjectsV2Request()
                .withBucketName(bucketName)
                .withPrefix(keyPrefix);

        ListObjectsV2Result result;
        do {
            result = s3.listObjectsV2(req);

            for (S3ObjectSummary objectSummary : result.getObjectSummaries()) {
                String key = objectSummary.getKey();

                // Skip if the object is just the directory itself (ends with /)
                if (key.endsWith("/")) {
                    continue;
                }

                File localFile = new File(key);
                File parentDir = localFile.getParentFile();
                if (!parentDir.exists() && !parentDir.mkdirs()) {
                    System.err.println("Failed to create directory: " + parentDir.getAbsolutePath());
                }

                System.out.println("Downloading: " + key);
                downloadFile(bucketName, key, localFile);
            }

            req.setContinuationToken(result.getNextContinuationToken());
        } while (result.isTruncated());
    }

    public static void downloadFile(String bucketName, String key, File localFile) {
        try {
            S3Object o = s3.getObject(bucketName, key);
            S3ObjectInputStream s3is = o.getObjectContent();
            FileOutputStream fos = new FileOutputStream(localFile);
            byte[] read_buf = new byte[1024];
            int read_len = 0;
            while ((read_len = s3is.read(read_buf)) > 0) {
                fos.write(read_buf, 0, read_len);
            }
            s3is.close();
            fos.close();
        } catch (IOException e) {
            System.err.println("Error downloading file " + key + ": " + e.getMessage());
        }
    }
}