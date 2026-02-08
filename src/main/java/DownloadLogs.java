import com.amazonaws.regions.Regions;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectInputStream;
import com.amazonaws.services.s3.model.S3ObjectSummary;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.zip.GZIPInputStream;

public class DownloadLogs {

    private static final String BUCKET_NAME = "collocation-extraction-1582407";
    private static final String PREFIX = "logs/";
    private static final String LOCAL_DIR = "logs";

    public static void main(String[] args) {
        System.out.println("=== Starting Log Download & Decompression Flow ===");

        // 1. Download
        downloadLogs();

        // 2. Decompress
        System.out.println("\n=== Starting Decompression ===");
        decompressAll();

        System.out.println("\n=== Flow Finished ===");
    }

    private static void downloadLogs() {
        System.out.println("Downloading logs from bucket: " + BUCKET_NAME + " with prefix: " + PREFIX);
        // Delete any existing logs before downloading new ones
        java.nio.file.Path logDir = java.nio.file.Paths.get(LOCAL_DIR);
        if (java.nio.file.Files.exists(logDir)) {
            try {
                java.nio.file.Files.walk(logDir)
                        .sorted(java.util.Comparator.reverseOrder())
                        .map(java.nio.file.Path::toFile)
                        .forEach(java.io.File::delete);
                System.out.println("Deleted existing log files in " + LOCAL_DIR);
            } catch (java.io.IOException e) {
                System.err.println("Failed to delete old logs: " + e.getMessage());
            }
        }

        AmazonS3 s3 = AmazonS3ClientBuilder.standard()
                .withRegion(Regions.US_EAST_1)
                .build();

        try {
            ListObjectsV2Request req = new ListObjectsV2Request()
                    .withBucketName(BUCKET_NAME)
                    .withPrefix(PREFIX);
            ListObjectsV2Result result;

            do {
                result = s3.listObjectsV2(req);

                for (S3ObjectSummary objectSummary : result.getObjectSummaries()) {
                    String key = objectSummary.getKey();

                    // Skip directory markers
                    if (key.endsWith("/")) {
                        continue;
                    }

                    File file = new File(key);
                    File parentDir = file.getParentFile();
                    if (parentDir != null && !parentDir.exists()) {
                        parentDir.mkdirs();
                    }

                    // Perform download
                    System.out.println("Downloading: " + key);
                    try (S3Object s3Object = s3.getObject(BUCKET_NAME, key);
                            S3ObjectInputStream inputStream = s3Object.getObjectContent();
                            FileOutputStream outputStream = new FileOutputStream(file)) {

                        byte[] buffer = new byte[1024];
                        int bytesRead;
                        while ((bytesRead = inputStream.read(buffer)) != -1) {
                            outputStream.write(buffer, 0, bytesRead);
                        }
                    } catch (IOException e) {
                        System.err.println("Failed to download " + key + ": " + e.getMessage());
                    }
                }
                req.setContinuationToken(result.getNextContinuationToken());
            } while (result.isTruncated());

            System.out.println("Download phase finished.");

        } catch (Exception e) {
            System.err.println("Error during download: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void decompressAll() {
        Path start = Paths.get(LOCAL_DIR);
        if (!Files.exists(start)) {
            System.out.println("No local logs directory found at: " + start.toAbsolutePath());
            return;
        }

        try {
            Files.walk(start)
                    .filter(p -> p.toString().endsWith(".gz"))
                    .forEach(p -> {
                        decompressFile(p);
                    });
        } catch (IOException e) {
            System.err.println("Error walking log directory: " + e.getMessage());
        }
    }

    private static void decompressFile(Path p) {
        String newName = p.toString().substring(0, p.toString().length() - 3); // remove .gz
        File outFile = new File(newName);

        // Skip if already decompressed
        if (outFile.exists()) {
            System.out.println("Skipping (already exists): " + newName);
            return;
        }

        System.out.print("Decompressing: " + p.getFileName() + " -> " + outFile.getName() + " ... ");
        try (GZIPInputStream gis = new GZIPInputStream(new FileInputStream(p.toFile()));
                FileOutputStream fos = new FileOutputStream(outFile)) {

            byte[] buffer = new byte[8192];
            int len;
            while ((len = gis.read(buffer)) > 0) {
                fos.write(buffer, 0, len);
            }
            System.out.println("Done.");
            // Delete the compressed .gz file after successful decompression
            try {
                Files.delete(p);
                System.out.println("Deleted compressed file: " + p.getFileName());
            } catch (IOException e) {
                System.err.println("Failed to delete compressed file: " + e.getMessage());
            }
        } catch (IOException e) {
            System.out.println("Failed: " + e.getMessage());
        }
    }

}
