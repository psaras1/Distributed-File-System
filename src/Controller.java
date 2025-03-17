import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class Controller {
  // Controller parameters
  private int cport;           // Port the controller listens on
  private int replicationFactor;  // Number of copies of each file
  private int timeout;         // Operation timeout in milliseconds
  private int rebalancePeriod; // Time between rebalance operations

  // Server socket for accepting connections
  private ServerSocket serverSocket;

  // Main method to start the Controller
  public static void main(String[] args) {
    // Validate and parse command line arguments
    if (args.length != 4) {
      System.out.println("Usage: java Controller cport R timeout rebalance_period");
      System.exit(1);
    }

    try {
      int cport = Integer.parseInt(args[0]);
      int r = Integer.parseInt(args[1]);
      int timeout = Integer.parseInt(args[2]);
      int rebalancePeriod = Integer.parseInt(args[3]);

      Controller controller = new Controller(cport, r, timeout, rebalancePeriod);
      controller.start();
    } catch (NumberFormatException e) {
      System.out.println("Invalid argument format.");
      System.exit(1);
    }
  }

  // Constructor
  public Controller(int cport, int replicationFactor, int timeout, int rebalancePeriod) {
    this.cport = cport;
    this.replicationFactor = replicationFactor;
    this.timeout = timeout;
    this.rebalancePeriod = rebalancePeriod;
  }

  // Start the Controller
  public void start() {
    try {
      // Create server socket
      serverSocket = new ServerSocket(cport);
      System.out.println("Controller started on port " + cport);

      // Main connection acceptance loop
      while (true) {
        Socket clientSocket = serverSocket.accept();
        // TODO: Handle incoming connections (Dstores or Clients)
        handleConnection(clientSocket);
      }
    } catch (IOException e) {
      System.err.println("Error starting Controller: " + e.getMessage());
    }
  }

  // Handle incoming connections
  private void handleConnection(Socket socket) {
    try {
      // Read first message to determine connection type
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      String firstMessage = reader.readLine();

      if (firstMessage == null) {
        socket.close();
        return;
      }

      // TODO: Implement connection handling logic
      // Check if this is a Dstore joining or a client request
      String[] tokens = firstMessage.split(" ");
      if (tokens[0].equals(Protocol.JOIN_TOKEN)) {
        // Handle Dstore join
        handleDstoreJoin(socket, tokens);
      } else {
        // Handle client request
        handleClientRequest(socket, firstMessage, reader);
      }
    } catch (IOException e) {
      System.err.println("Error handling connection: " + e.getMessage());
    }
  }

  // Handle Dstore joining the system
  private void handleDstoreJoin(Socket socket, String[] tokens) {
    // TODO: Implement Dstore join logic
    System.out.println("Dstore join request received");
  }

  // Handle client requests
  private void handleClientRequest(Socket socket, String firstMessage, BufferedReader reader) {
    // TODO: Implement request handling for different operations
    System.out.println("Client request received: " + firstMessage);
  }
}