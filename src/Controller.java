import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class Controller {
  private int cport;
  private int replicationFactor;
  private int timeout;
  private int rebalancePeriod;
  private ServerSocket serverSocket;

  // Store Dstore connections
  private Map<Integer, Socket> dstoreConnections = new ConcurrentHashMap<>();
  private Map<Integer, PrintWriter> dstoreWriters = new ConcurrentHashMap<>();
  private Map<Integer, BufferedReader> dstoreReaders = new ConcurrentHashMap<>();

  // Index to track files
  private Map<String, FileInfo> index = new ConcurrentHashMap<>();

  // Queue for client operations during rebalance
  private BlockingQueue<ClientOperation> pendingClientOperations = new LinkedBlockingQueue<>();

  // Flag to indicate if rebalance is in progress
  private volatile boolean rebalanceInProgress = false;

  // Locks for synchronization
  private final Object indexLock = new Object();

  // Enum for file states
  enum FileState {
    STORE_IN_PROGRESS,
    STORE_COMPLETE,
    REMOVE_IN_PROGRESS
  }

  // Class to store file information
  class FileInfo {
    String filename;
    long filesize;
    FileState state;
    Set<Integer> dstores;

    public FileInfo(String filename, long filesize, FileState state) {
      this.filename = filename;
      this.filesize = filesize;
      this.state = state;
      this.dstores = new HashSet<>();
    }
  }

  // Class to store pending client operations
  class ClientOperation {
    Socket clientSocket;
    String operation;
    String[] params;

    public ClientOperation(Socket clientSocket, String operation, String[] params) {
      this.clientSocket = clientSocket;
      this.operation = operation;
      this.params = params;
    }
  }

  public Controller(int cport, int replicationFactor, int timeout, int rebalancePeriod) {
    this.cport = cport;
    this.replicationFactor = replicationFactor;
    this.timeout = timeout;
    this.rebalancePeriod = rebalancePeriod;
  }

  public void start() {
    try {
      // Create server socket to listen for connections
      serverSocket = new ServerSocket(cport);
      System.out.println("Controller started on port " + cport);

      // Start rebalance timer
      Timer rebalanceTimer = new Timer(true);
      rebalanceTimer.schedule(new TimerTask() {
        @Override
        public void run() {
          if (dstoreConnections.size() >= replicationFactor && !rebalanceInProgress) {
            startRebalance();
          }
        }
      }, rebalancePeriod * 1000, rebalancePeriod * 1000);

      // Accept connections
      while (true) {
        Socket clientSocket = serverSocket.accept();

        // Handle each connection in a new thread
        new Thread(() -> handleConnection(clientSocket)).start();
      }
    } catch (IOException e) {
      System.err.println("Error starting controller: " + e.getMessage());
    }
  }

  private void handleConnection(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);

      String message = reader.readLine();
      if (message == null) {
        socket.close();
        return;
      }

      String[] parts = message.split(" ");
      String command = parts[0];

      if (command.equals("JOIN")) {
        handleJoin(socket, reader, writer, parts);
      } else {
        // Client connection
        handleClientOperation(socket, message);
      }
    } catch (IOException e) {
      System.err.println("Error handling connection: " + e.getMessage());
      try {
        socket.close();
      } catch (IOException ex) {
        // Ignore
      }
    }
  }

  private void handleJoin(Socket socket, BufferedReader reader, PrintWriter writer, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Malformed JOIN message");
      return;
    }

    try {
      int dstorePort = Integer.parseInt(parts[1]);
      System.out.println("Dstore joined from port " + dstorePort);

      // Store the connection
      dstoreConnections.put(dstorePort, socket);
      dstoreReaders.put(dstorePort, reader);
      dstoreWriters.put(dstorePort, writer);

      // Start a thread to listen for messages from this Dstore
      new Thread(() -> listenForDstoreMessages(dstorePort, reader)).start();

      // Start rebalance if needed
      if (dstoreConnections.size() >= replicationFactor && !rebalanceInProgress) {
        startRebalance();
      }
    } catch (NumberFormatException e) {
      System.err.println("Invalid port number in JOIN message");
    }
  }

  private void listenForDstoreMessages(int dstorePort, BufferedReader reader) {
    try {
      String message;
      while ((message = reader.readLine()) != null) {
        handleDstoreMessage(dstorePort, message);
      }
    } catch (IOException e) {
      System.err.println("Error reading from Dstore " + dstorePort + ": " + e.getMessage());
      handleDstoreDisconnection(dstorePort);
    }
  }

  private void handleDstoreMessage(int dstorePort, String message) {
    System.out.println("Message from Dstore " + dstorePort + ": " + message);
    String[] parts = message.split(" ");
    String command = parts[0];

    // TODO: Handle different messages from Dstore
    if (command.equals("STORE_ACK")) {
      handleStoreAck(dstorePort, parts);
    } else if (command.equals("REMOVE_ACK")) {
      handleRemoveAck(dstorePort, parts);
    } else if (command.equals("LIST")) {
      handleListResponse(dstorePort, parts);
    } else if (command.equals("REBALANCE_COMPLETE")) {
      handleRebalanceComplete(dstorePort);
    } else if (command.equals("ERROR_FILE_DOES_NOT_EXIST")) {
      handleErrorFileDoesNotExist(dstorePort, parts);
    } else {
      System.err.println("Unknown command from Dstore: " + command);
    }
  }

  private void handleDstoreDisconnection(int dstorePort) {
    // Remove the Dstore from our records
    dstoreConnections.remove(dstorePort);
    dstoreReaders.remove(dstorePort);
    dstoreWriters.remove(dstorePort);

    System.out.println("Dstore " + dstorePort + " disconnected");

    // Update the index to remove references to this Dstore
    synchronized (indexLock) {
      for (FileInfo fileInfo : index.values()) {
        fileInfo.dstores.remove(dstorePort);
      }
    }

    // Start rebalance if we still have enough Dstores
    if (dstoreConnections.size() >= replicationFactor && !rebalanceInProgress) {
      startRebalance();
    }
  }

  private void handleClientOperation(Socket clientSocket, String message) {
    if (rebalanceInProgress) {
      // Queue the operation to be processed after rebalance
      String[] parts = message.split(" ");
      String command = parts[0];
      pendingClientOperations.add(new ClientOperation(clientSocket, command, parts));
      return;
    }

    // Process the client operation
    // TODO: Implement this
  }

  private void handleStoreAck(int dstorePort, String[] parts) {
    // TODO: Implement this
  }

  private void handleRemoveAck(int dstorePort, String[] parts) {
    // TODO: Implement this
  }

  private void handleListResponse(int dstorePort, String[] parts) {
    // TODO: Implement this
  }

  private void handleRebalanceComplete(int dstorePort) {
    // TODO: Implement this
  }

  private void handleErrorFileDoesNotExist(int dstorePort, String[] parts) {
    // TODO: Implement this
  }

  private void startRebalance() {
    // TODO: Implement the rebalance operation
    System.out.println("Starting rebalance operation");
    rebalanceInProgress = true;

    // For now, just set rebalance as complete
    finishRebalance();
  }

  private void finishRebalance() {
    rebalanceInProgress = false;

    // Process pending operations
    while (!pendingClientOperations.isEmpty()) {
      try {
        ClientOperation op = pendingClientOperations.take();
        // TODO: Process the operation
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }

  public static void main(String[] args) {
    if (args.length != 4) {
      System.out.println("Usage: java Controller cport R timeout rebalance_period");
      return;
    }

    try {
      int cport = Integer.parseInt(args[0]);
      int r = Integer.parseInt(args[1]);
      int timeout = Integer.parseInt(args[2]);
      int rebalancePeriod = Integer.parseInt(args[3]);

      Controller controller = new Controller(cport, r, timeout, rebalancePeriod);
      controller.start();
    } catch (NumberFormatException e) {
      System.err.println("Invalid argument: " + e.getMessage());
    }
  }
}