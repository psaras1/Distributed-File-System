import java.io.*;
import java.net.*;

public class SimpleTest {
  public static void main(String[] args) {
    if (args.length != 2) {
      System.out.println("Usage: java SimpleTest cport timeout");
      return;
    }

    int cport = Integer.parseInt(args[0]);
    int timeout = Integer.parseInt(args[1]);

    try {
      // Create a small test file
      String content = "test file for the distributed file system.";
      File testFile = new File("test_file1.txt");
      try (FileWriter writer = new FileWriter(testFile)) {
        writer.write(content);
      }

      System.out.println("Created test file with content: " + content);
      System.out.println("File size: " + testFile.length() + " bytes");

      // Manual test using sockets
      try (Socket controllerSocket = new Socket("localhost", cport)) {
        controllerSocket.setSoTimeout(timeout);

        System.out.println("Connected to controller on port " + cport);

        // Setup I/O
        BufferedReader reader = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));
        PrintWriter writer = new PrintWriter(controllerSocket.getOutputStream(), true);

        // Send STORE command
        writer.println("STORE test_file.txt " + testFile.length());
        System.out.println("Sent: STORE test_file.txt " + testFile.length());

        // Read controller response
        String response = reader.readLine();
        System.out.println("Received: " + response);

        if (response != null && response.startsWith("STORE_TO")) {
          String[] parts = response.split(" ");
          System.out.println("Controller selected " + (parts.length - 1) + " Dstores");

          // Read file content
          byte[] fileContent = new byte[(int) testFile.length()];
          try (FileInputStream fis = new FileInputStream(testFile)) {
            fis.read(fileContent);
          }

          // Connect to each Dstore and send the file
          for (int i = 1; i < parts.length; i++) {
            int dstorePort = Integer.parseInt(parts[i]);
            System.out.println("\nConnecting to Dstore on port " + dstorePort);

            try {
              Socket dstoreSocket = new Socket("localhost", dstorePort);
              dstoreSocket.setSoTimeout(timeout);

              BufferedReader dstoreReader = new BufferedReader(
                  new InputStreamReader(dstoreSocket.getInputStream()));
              PrintWriter dstoreWriter = new PrintWriter(
                  dstoreSocket.getOutputStream(), true);

              // Send STORE command to Dstore
              String storeCmd = "STORE test_file.txt " + testFile.length();
              System.out.println("Sending to Dstore " + dstorePort + ": " + storeCmd);
              dstoreWriter.println(storeCmd);
              dstoreWriter.flush();

              // Wait for ACK
              String dstoreResponse = dstoreReader.readLine();
              System.out.println("Received from Dstore " + dstorePort + ": " + dstoreResponse);

              if ("ACK".equals(dstoreResponse)) {
                // Send file content
                System.out.println("Sending file content (" + fileContent.length + " bytes) to Dstore " + dstorePort);
                OutputStream dstoreOut = dstoreSocket.getOutputStream();
                dstoreOut.write(fileContent);
                dstoreOut.flush();
                System.out.println("File content sent to Dstore " + dstorePort);

                // Close this Dstore connection after sending
                dstoreSocket.close();
                System.out.println("Closed connection to Dstore " + dstorePort);
              } else {
                System.out.println("Did not receive ACK from Dstore " + dstorePort);
                dstoreSocket.close();
              }
            } catch (Exception e) {
              System.out.println("Error communicating with Dstore " + dstorePort + ": " + e.getMessage());
              e.printStackTrace();
            }
          }

          // Wait for STORE_COMPLETE from controller
          System.out.println("\nWaiting for STORE_COMPLETE from controller...");
          response = reader.readLine();
          System.out.println("Received from controller: " + response);

          if ("STORE_COMPLETE".equals(response)) {
            System.out.println("✅ Store operation completed successfully");
          } else {
            System.out.println("❌ Store operation failed: " + response);
          }
        }
      }

    } catch (Exception e) {
      System.out.println("Error: " + e.getMessage());
      e.printStackTrace();
    }
  }
}