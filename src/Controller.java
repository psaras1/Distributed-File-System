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

  // Stores connected Dstores
  private ConcurrentMap<Integer, DstoreInfo> connectedDstores;

  // File index to track files
  private FileIndex fileIndex;

  // Executor for handling concurrent operations
  private ExecutorService executorService;

  // Scheduled executor for periodic rebalancing
  private ScheduledExecutorService rebalanceScheduler;

  // Nested class to hold Dstore information
  private class DstoreInfo {
    private int port;
    private Socket socket;
    private PrintWriter writer;
    private BufferedReader reader;

    public DstoreInfo(int port, Socket socket) throws IOException {
      this.port = port;
      this.socket = socket;
      this.writer = new PrintWriter(socket.getOutputStream(), true);
      this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
    }

    public int getPort() { return port; }
    public Socket getSocket() { return socket; }
    public PrintWriter getWriter() { return writer; }
    public BufferedReader getReader() { return reader; }
  }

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

    // Initialize data structures
    this.connectedDstores = new ConcurrentHashMap<>();
    this.fileIndex = new FileIndex();
    this.executorService = Executors.newCachedThreadPool();
    this.rebalanceScheduler = Executors.newScheduledThreadPool(1);
  }

  // Start the Controller
  public void start() {
    try {
      // Create server socket
      serverSocket = new ServerSocket(cport);
      System.out.println("Controller started on port " + cport);

      // Schedule periodic rebalancing
      rebalanceScheduler.scheduleAtFixedRate(
          this::performRebalance,
          rebalancePeriod,
          rebalancePeriod,
          TimeUnit.SECONDS
      );

      // Main connection acceptance loop
      while (true) {
        Socket clientSocket = serverSocket.accept();
        executorService.submit(() -> handleConnection(clientSocket));
      }
    } catch (IOException e) {
      System.err.println("Error starting Controller: " + e.getMessage());
    } finally {
      shutdown();
    }
  }

  // Shutdown method to clean up resources
  private void shutdown() {
    try {
      if (serverSocket != null && !serverSocket.isClosed()) {
        serverSocket.close();
      }

      executorService.shutdown();
      rebalanceScheduler.shutdown();

      // Close all Dstore connections
      for (DstoreInfo dstore : connectedDstores.values()) {
        try {
          dstore.getSocket().close();
        } catch (IOException e) {
          System.err.println("Error closing Dstore connection: " + e.getMessage());
        }
      }
    } catch (IOException e) {
      System.err.println("Error during shutdown: " + e.getMessage());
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
      try {
        socket.close();
      } catch (IOException ex) {
        System.err.println("Error closing socket: " + ex.getMessage());
      }
    }
  }

  // Handle Dstore joining the system
  private void handleDstoreJoin(Socket socket, String[] tokens) {
    try {
      // Validate JOIN message
      if (tokens.length != 2) {
        System.err.println("Invalid JOIN message");
        socket.close();
        return;
      }

      // Parse Dstore port
      int dstorePort = Integer.parseInt(tokens[1]);

      // Create DstoreInfo and add to connected Dstores
      DstoreInfo dstoreInfo = new DstoreInfo(dstorePort, socket);

      // Add to connected Dstores
      DstoreInfo previousDstore = connectedDstores.put(dstorePort, dstoreInfo);

      // Log the join
      System.out.println("Dstore joined on port " + dstorePort);

      // If this is a new Dstore and we have enough Dstores, trigger rebalance
      if (connectedDstores.size() >= replicationFactor) {
        executorService.submit(this::performRebalance);
      }

      // Start a thread to monitor this Dstore's connection
      executorService.submit(() -> monitorDstoreConnection(dstorePort, dstoreInfo));

    } catch (NumberFormatException | IOException e) {
      System.err.println("Error processing Dstore join: " + e.getMessage());
      try {
        socket.close();
      } catch (IOException ex) {
        System.err.println("Error closing socket: " + ex.getMessage());
      }
    }
  }

  // Monitor a Dstore's connection
  private void monitorDstoreConnection(int dstorePort, DstoreInfo dstoreInfo) {
    try {
      BufferedReader reader = dstoreInfo.getReader();
      String message;

      // Read messages from this Dstore
      while ((message = reader.readLine()) != null) {
        // TODO: Handle specific Dstore messages
        System.out.println("Message from Dstore " + dstorePort + ": " + message);
      }
    } catch (IOException e) {
      System.err.println("Dstore connection lost: " + dstorePort);
    } finally {
      // Remove the Dstore from connected Dstores
      connectedDstores.remove(dstorePort);

      try {
        dstoreInfo.getSocket().close();
      } catch (IOException e) {
        System.err.println("Error closing Dstore socket: " + e.getMessage());
      }

      // If we still have enough Dstores, trigger rebalance
      if (connectedDstores.size() >= replicationFactor) {
        executorService.submit(this::performRebalance);
      }
    }
  }

  // Handle client requests
  private void handleClientRequest(Socket socket, String firstMessage, BufferedReader reader) {
    try {
      // Create writer for sending responses
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);

      // Process the first message based on its type
      processClientMessage(socket, firstMessage, reader, writer);

      // Continue processing messages from this client
      String message;
      while ((message = reader.readLine()) != null) {
        processClientMessage(socket, message, reader, writer);
      }
    } catch (IOException e) {
      System.err.println("Error handling client request: " + e.getMessage());
    } finally {
      try {
        socket.close();
      } catch (IOException e) {
        System.err.println("Error closing client socket: " + e.getMessage());
      }
    }
  }

  // Process a specific client message
  private void processClientMessage(Socket socket, String message, BufferedReader reader, PrintWriter writer) {
    String[] tokens = message.split(" ");

    // Check if we have enough Dstores
    if (connectedDstores.size() < replicationFactor) {
      writer.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
      return;
    }

    // Route message based on its type
    switch (tokens[0]) {
      case Protocol.LIST_TOKEN:
        handleListRequest(writer);
        break;
      default:
        System.err.println("Unhandled client message: " + message);
    }
  }

  // Handle LIST request from client
  private void handleListRequest(PrintWriter writer) {
    // Get list of complete files
    List<String> completeFiles = fileIndex.getCompleteFiles();

    // Build response
    StringBuilder response = new StringBuilder(Protocol.LIST_TOKEN);
    for (String file : completeFiles) {
      response.append(" ").append(file);
    }

    // Send response
    writer.println(response.toString());
  }

  // Rebalance operation
  private void performRebalance() {
    // Synchronize to ensure only one rebalance runs at a time
    synchronized (this) {
      // Check if we have enough Dstores
      if (connectedDstores.size() < replicationFactor) {
        System.out.println("Not enough Dstores for rebalancing");
        return;
      }

      System.out.println("Starting rebalance operation");

      // Collect file information from each Dstore
      Map<Integer, Set<String>> dstoreFiles = new ConcurrentHashMap<>();
      for (Map.Entry<Integer, DstoreInfo> entry : connectedDstores.entrySet()) {
        try {
          // Send LIST command to each Dstore
          PrintWriter writer = entry.getValue().getWriter();
          writer.println(Protocol.LIST_TOKEN);

          // TODO: In a complete implementation, wait for and process responses
          // For now, we'll simulate this
          dstoreFiles.put(entry.getKey(), new HashSet<>());
        } catch (Exception e) {
          System.err.println("Error during rebalance LIST: " + e.getMessage());
        }
      }

      // Calculate target number of files per Dstore
      int totalFiles = fileIndex.getCompleteFiles().size();
      int numDstores = connectedDstores.size();
      int targetFilesLower = (totalFiles * replicationFactor) / numDstores;
      int targetFilesUpper = (int) Math.ceil((double)(totalFiles * replicationFactor) / numDstores);

      // Identify Dstores that need to send or remove files
      List<Integer> overloadedDstores = new ArrayList<>();
      List<Integer> underloadedDstores = new ArrayList<>();

      for (Map.Entry<Integer, Set<String>> entry : dstoreFiles.entrySet()) {
        int dstorePort = entry.getKey();
        int fileCount = entry.getValue().size();

        if (fileCount > targetFilesUpper) {
          overloadedDstores.add(dstorePort);
        } else if (fileCount < targetFilesLower) {
          underloadedDstores.add(dstorePort);
        }
      }

      // TODO: Implement actual file movement logic
      // This is a simplified stub
      System.out.println("Rebalance operation completed");
      System.out.println("Overloaded Dstores: " + overloadedDstores);
      System.out.println("Underloaded Dstores: " + underloadedDstores);
    }
  }
}