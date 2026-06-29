import java.io.*;
import java.net.*;

public class TestClient {
  public static void main(String[] args) {
    if (args.length != 2) {
      System.out.println("Usage: java TestClient2 cport timeout");
      return;
    }

    int cport = Integer.parseInt(args[0]);
    int timeout = Integer.parseInt(args[1]);

    try {
      // Create a small test file
      String content = "test file for the distributed file system.";
      File testFile = new File("test_file.txt");
      try (FileWriter writer = new FileWriter(testFile)) {
        writer.write(content);
      }

      System.out.println("Created test file with content: " + content);
      System.out.println("File size: " + testFile.length() + " bytes");

      // Test connection to Controller
      try (Socket socket = new Socket("localhost", cport)) {
        socket.setSoTimeout(timeout);

        BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);

        // Test LIST operation
        writer.println("LIST");
        String response = reader.readLine();
        System.out.println("LIST response: " + response);

        // Test STORE operation
        writer.println("STORE test_file.txt " + testFile.length());
        response = reader.readLine();
        System.out.println("STORE response: " + response);

        if (response != null && response.startsWith("STORE_TO")) {
          String[] parts = response.split(" ");
          System.out.println("Controller selected " + (parts.length - 1) + " Dstores");

          // Read file content
          byte[] fileContent = new byte[(int) testFile.length()];
          try (FileInputStream fis = new FileInputStream(testFile)) {
            fis.read(fileContent);
          }

          // Send file to each Dstore
          for (int i = 1; i < parts.length; i++) {
            int dstorePort = Integer.parseInt(parts[i]);
            System.out.println("\nConnecting to Dstore on port " + dstorePort);

            try (Socket dstoreSocket = new Socket("localhost", dstorePort)) {
              dstoreSocket.setSoTimeout(timeout);

              BufferedReader dstoreReader = new BufferedReader(
                  new InputStreamReader(dstoreSocket.getInputStream()));
              PrintWriter dstoreWriter = new PrintWriter(dstoreSocket.getOutputStream(), true);
              OutputStream dstoreOut = dstoreSocket.getOutputStream();

              // Send STORE command
              dstoreWriter.println("STORE test_file.txt " + testFile.length());
              System.out.println("Sent STORE to Dstore " + dstorePort);

              // Wait for ACK
              String ack = dstoreReader.readLine();
              System.out.println("Received from Dstore: " + ack);

              if ("ACK".equals(ack)) {
                // Send file content
                dstoreOut.write(fileContent);
                dstoreOut.flush();
                System.out.println("Sent file content to Dstore " + dstorePort);
              }
            } catch (Exception e) {
              System.out.println("Error with Dstore " + dstorePort + ": " + e.getMessage());
            }
          }

          // Wait for STORE_COMPLETE
          response = reader.readLine();
          System.out.println("\nReceived from Controller: " + response);

          if ("STORE_COMPLETE".equals(response)) {
            System.out.println("✅ Store operation completed successfully");
          } else {
            System.out.println("❌ Store operation failed");
          }
        }
      }
    } catch (Exception e) {
      System.out.println("Error: " + e.getMessage());
      e.printStackTrace();
    }
  }
}