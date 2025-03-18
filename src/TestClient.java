import java.io.File;
import java.io.FileWriter;
import java.io.IOException;

public class TestClient {
  public static void main(String[] args) {
    if (args.length != 2) {
      System.out.println("Usage: java TestClient cport timeout");
      return;
    }

    int cport = Integer.parseInt(args[0]);
    int timeout = Integer.parseInt(args[1]);

    try {
      // Create a test file
      File testFile = new File("test_file.txt");
      try (FileWriter writer = new FileWriter(testFile)) {
        writer.write("testing the distributed file system.");
      }

      // Create client with correct parameters
      Client client = new Client(cport, timeout, Logger.LoggingType.ON_FILE_AND_TERMINAL);
      client.connect();

      // Test store operation
      System.out.println("Testing STORE operation...");
      client.store(testFile);
      System.out.println("Store successful.");

      // Test list operation
      System.out.println("Testing LIST operation...");
      String[] files = client.list();
      System.out.println("Files in system: " + (files.length > 0 ? String.join(", ", files) : "none"));

      // Test load operation
      System.out.println("Testing LOAD operation...");
      File outputFolder = new File("output");
      outputFolder.mkdir();
      client.load("test_file.txt", outputFolder);
      System.out.println("Load successful, file saved to output folder.");

      // Test remove operation
      System.out.println("Testing REMOVE operation...");
      client.remove("test_file.txt");
      System.out.println("Remove successful.");

      // Verify file is gone
      files = client.list();
      System.out.println("Files after removal: " + (files.length > 0 ? String.join(", ", files) : "none"));

      client.disconnect();

    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}