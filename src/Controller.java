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
  // Handle store request
  private void handleStoreRequest(String filename, int filesize, PrintWriter writer) {
    // Check if file already exists
    if (fileIndex.fileExists(filename)) {
      writer.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
      return;
    }

    // Add file to index
    fileIndex.addFile(filename, filesize);

    // Select R Dstores for storing the file
    List<Integer> selectedDstorePorts = selectDstoresForStore(filesize);

    // Prepare STORE_TO response
    StringBuilder storeToMessage = new StringBuilder(Protocol.STORE_TO_TOKEN);
    for (int port : selectedDstorePorts) {
      storeToMessage.append(" ").append(port);
    }

    // Send STORE_TO response
    writer.println(storeToMessage.toString());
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
  // Rebalance operation
  private void performRebalance() {
    // Synchronize to ensure only one rebalance runs at a time
    synchronized (this) {
      // Check if we have enough Dstores
      if (connectedDstores.size() < replicationFactor) {
        System.out.println("Not enough Dstores for rebalancing (need " +
            replicationFactor + ", have " + connectedDstores.size() + ")");
        return;
      }

      System.out.println("Starting rebalance operation");

      // Collect file information from each Dstore with a CountDownLatch
      Map<Integer, Set<String>> dstoreFiles = new ConcurrentHashMap<>();
      CountDownLatch listLatch = new CountDownLatch(connectedDstores.size());

      for (Map.Entry<Integer, DstoreInfo> entry : connectedDstores.entrySet()) {
        int dstorePort = entry.getKey();
        DstoreInfo dstoreInfo = entry.getValue();

        // Create a set for this Dstore's files
        dstoreFiles.put(dstorePort, ConcurrentHashMap.newKeySet());

        // Start a thread to handle LIST response
        executorService.submit(() -> {
          try {
            // Send LIST command
            PrintWriter writer = dstoreInfo.getWriter();
            writer.println(Protocol.LIST_TOKEN);

            // Wait for and process response
            BufferedReader reader = dstoreInfo.getReader();
            String response = reader.readLine();

            if (response != null && response.startsWith(Protocol.LIST_TOKEN)) {
              // Parse file list
              String[] tokens = response.split(" ");
              Set<String> files = dstoreFiles.get(dstorePort);

              // Add files (skip the first token which is the LIST command)
              for (int i = 1; i < tokens.length; i++) {
                files.add(tokens[i]);
              }

              System.out.println("Dstore " + dstorePort + " files: " + files);
            }
          } catch (IOException e) {
            System.err.println("Error getting file list from Dstore " + dstorePort);
          } finally {
            listLatch.countDown();
          }
        });
      }

      // Wait for all responses
      try {
        boolean completed = listLatch.await(timeout, TimeUnit.MILLISECONDS);
        if (!completed) {
          System.err.println("Rebalance LIST operation timed out");
          return;
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }

      // Analyze file distribution
      int totalFiles = dstoreFiles.values().stream()
          .mapToInt(Set::size)
          .sum();
      int numDstores = connectedDstores.size();

      // Calculate target number of files per Dstore
      int targetFilesLower = (totalFiles * replicationFactor) / numDstores;
      int targetFilesUpper = (int) Math.ceil((double)(totalFiles * replicationFactor) / numDstores);

      System.out.println("Rebalance Analysis:");
      System.out.println("Total Files: " + totalFiles);
      System.out.println("Number of Dstores: " + numDstores);
      System.out.println("Target Files per Dstore: " + targetFilesLower + "-" + targetFilesUpper);

      // Analyze current distribution
      for (Map.Entry<Integer, Set<String>> entry : dstoreFiles.entrySet()) {
        int dstorePort = entry.getKey();
        int fileCount = entry.getValue().size();

        System.out.println("Dstore " + dstorePort + " has " + fileCount + " files");

        if (fileCount > targetFilesUpper) {
          System.out.println("Dstore " + dstorePort + " is overloaded");
        } else if (fileCount < targetFilesLower) {
          System.out.println("Dstore " + dstorePort + " is underloaded");
        }
      }

      System.out.println("Rebalance operation completed");
    }
  }

  // Process a specific client message
  private void processClientMessage(Socket socket, String message, BufferedReader reader, PrintWriter writer) throws IOException {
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
      case Protocol.STORE_TOKEN:
        if (tokens.length == 3) {
          try {
            handleStoreRequest(socket, tokens[1], Integer.parseInt(tokens[2]), reader, writer);
          } catch (NumberFormatException e) {
            System.err.println("Invalid STORE message format: " + message);
          }
        } else {
          System.err.println("Invalid STORE message format: " + message);
        }
        break;
      default:
        System.err.println("Unhandled client message: " + message);
    }
  }

  // Handle store request
  private void handleStoreRequest(Socket clientSocket, String filename, int filesize, BufferedReader reader, PrintWriter writer) throws IOException {
    // Check if file already exists
    if (fileIndex.fileExists(filename)) {
      writer.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
      return;
    }

    // Ensure filesize is valid
    if (filesize <= 0 || filesize > 100 * 1024) { // 100KB max file size
      System.err.println("Invalid file size for " + filename + ": " + filesize);
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
      return;
    }

    // Add file to index
    fileIndex.addFile(filename, filesize);

    // Select R Dstores for storing the file
    List<Integer> selectedDstorePorts = selectDstoresForStore(filesize);

    // Ensure we have enough Dstores
    if (selectedDstorePorts.size() < replicationFactor) {
      fileIndex.removeFile(filename);
      writer.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
      return;
    }

    // Prepare STORE_TO response
    StringBuilder storeToMessage = new StringBuilder(Protocol.STORE_TO_TOKEN);
    for (int port : selectedDstorePorts) {
      storeToMessage.append(" ").append(port);
    }

    // Send STORE_TO response
    writer.println(storeToMessage.toString());

    // Wait for STORE confirmation from Dstores
    CountDownLatch storeLatch = new CountDownLatch(replicationFactor);

    // Submit a task to wait for STORE_ACK from Dstores
    executorService.submit(() -> {
      try {
        // Wait for all Dstores to send STORE_ACK or timeout
        boolean completed = storeLatch.await(timeout, TimeUnit.MILLISECONDS);

        if (completed) {
          // Mark store as complete
          fileIndex.markStoreComplete(filename);

          // Inform client of successful store
          writer.println(Protocol.STORE_COMPLETE_TOKEN);
        } else {
          // Remove file from index if store didn't complete in time
          fileIndex.removeFile(filename);
          System.err.println("Store operation for " + filename + " timed out");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        fileIndex.removeFile(filename);
      }
    });
  }

  // Select Dstores for storing a file
  private List<Integer> selectDstoresForStore(int filesize) {
    // Get list of Dstore ports
    List<Integer> dstorePorts = new ArrayList<>(connectedDstores.keySet());

    // Sort Dstores by number of files they currently store
    dstorePorts.sort(Comparator.comparingInt(port ->
        fileIndex.getFilesOnDstore(port).size()
    ));

    // Return first R Dstores
    return dstorePorts.subList(0, Math.min(replicationFactor, dstorePorts.size()));
  }
}