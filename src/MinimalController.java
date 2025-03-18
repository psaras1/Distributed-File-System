import java.io.*;
import java.net.*;

public class MinimalController {
  public static void main(String[] args) {
    if (args.length != 1) {
      System.out.println("Usage: java MinimalController port");
      System.exit(1);
    }

    int port = Integer.parseInt(args[0]);

    try (ServerSocket serverSocket = new ServerSocket(port)) {
      System.out.println("Minimal Controller started on port " + port);

      while (true) {
        try (Socket clientSocket = serverSocket.accept()) {
          System.out.println("Client connected from " + clientSocket.getInetAddress());

          // Set timeout to avoid hanging
          clientSocket.setSoTimeout(30000);

          // Create readers and writers
          BufferedReader reader = new BufferedReader(
              new InputStreamReader(clientSocket.getInputStream()));
          PrintWriter writer = new PrintWriter(
              new OutputStreamWriter(clientSocket.getOutputStream()), true);

          // Read client request
          String request = reader.readLine();
          System.out.println("Received: " + request);

          if (request != null && request.startsWith("STORE")) {
            // Immediately respond with STORE_TO
            String response = "STORE_TO 10001 10002 10003";
            System.out.println("Sending: " + response);
            writer.println(response);
            writer.flush();
            System.out.println("Response sent");

            // Sleep to simulate waiting for ACKs (in real code this would wait for actual ACKs)
            Thread.sleep(5000);

            // Send STORE_COMPLETE
            String complete = "STORE_COMPLETE";
            System.out.println("Sending: " + complete);
            writer.println(complete);
            writer.flush();
            System.out.println("Complete response sent");
          }
        } catch (Exception e) {
          System.err.println("Error handling client: " + e.getMessage());
          e.printStackTrace();
        }
      }
    } catch (IOException e) {
      System.err.println("Server error: " + e.getMessage());
      e.printStackTrace();
    }
  }
}