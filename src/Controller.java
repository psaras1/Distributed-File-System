import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class Controller {
  private final int cport;
  private final int replicationFactor;
  private final int timeout;
  private final int rebalancePeriod;
  private ServerSocket serverSocket;
  private final ConcurrentMap<Integer, DstoreInfo> connectedDstores;
  private final FileIndex fileIndex;
  private final ExecutorService executorService;
  private final ScheduledExecutorService rebalanceScheduler;
  private boolean rebalanceInProgress = false;
  private final Object rebalanceLock = new Object();
  private final Map<String, CountDownLatch> operationLatches = new ConcurrentHashMap<>();
  private final Map<String, Set<Integer>> acknowledgedDstores = new ConcurrentHashMap<>();
  private final Map<String, Set<Integer>> loadBalanceTracker = new ConcurrentHashMap<>();

  public static void main(String[] args) {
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

  public Controller(int cport, int replicationFactor, int timeout, int rebalancePeriod) {
    this.cport = cport;
    this.replicationFactor = replicationFactor;
    this.timeout = timeout;
    this.rebalancePeriod = rebalancePeriod;
    this.connectedDstores = new ConcurrentHashMap<>();
    this.fileIndex = new FileIndex();
    this.executorService = Executors.newCachedThreadPool();
    this.rebalanceScheduler = Executors.newScheduledThreadPool(1);
  }

  public void start() {
    try {
      serverSocket = new ServerSocket(cport);
      System.out.println("Controller started on port " + cport);

      // Schedule rebalance operation
      rebalanceScheduler.scheduleAtFixedRate(
          () -> {
            try {
              performRebalance();
            } catch (Exception e) {
              System.err.println("Error in rebalance: " + e.getMessage());
            }
          },
          rebalancePeriod,
          rebalancePeriod,
          TimeUnit.SECONDS
      );

      while (true) {
        Socket socket = serverSocket.accept();
        System.out.println("New connection accepted");
        executorService.submit(() -> handleConnection(socket));
      }
    } catch (IOException e) {
      System.err.println("Error starting Controller: " + e.getMessage());
      shutdown();
    }
  }

  private void shutdown() {
    try {
      if (serverSocket != null && !serverSocket.isClosed()) {
        serverSocket.close();
      }
      executorService.shutdown();
      rebalanceScheduler.shutdown();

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

  private void handleConnection(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      String firstLine = reader.readLine();

      if (firstLine == null) {
        socket.close();
        return;
      }

      String[] parts = firstLine.split(" ");

      if (parts[0].equals(Protocol.JOIN_TOKEN)) {
        handleDstoreJoin(socket, parts);
      } else {
        handleClientRequest(socket, firstLine, reader);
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

  private void handleDstoreJoin(Socket socket, String[] parts) {
    try {
      if (parts.length != 2) {
        System.err.println("Invalid JOIN message");
        socket.close();
        return;
      }

      int port = Integer.parseInt(parts[1]);
      DstoreInfo dstoreInfo = new DstoreInfo(port, socket);

      connectedDstores.put(port, dstoreInfo);
      System.out.println("Dstore joined on port " + port);

      // Monitor connection
      executorService.submit(() -> monitorDstoreConnection(port, dstoreInfo));

      // Trigger rebalance if we have enough Dstores
      if (connectedDstores.size() >= replicationFactor) {
        executorService.submit(this::performRebalance);
      }
    } catch (Exception e) {
      System.err.println("Error processing Dstore join: " + e.getMessage());
      try {
        socket.close();
      } catch (IOException ex) {
        System.err.println("Error closing Dstore socket: " + ex.getMessage());
      }
    }
  }

  private void monitorDstoreConnection(int port, DstoreInfo dstoreInfo) {
    try {
      BufferedReader reader = dstoreInfo.getReader();
      String line;
      while ((line = reader.readLine()) != null) {
        System.out.println("Message from Dstore " + port + ": " + line);
        handleDstoreMessage(port, line);
      }
    } catch (IOException e) {
      // Connection lost
      connectedDstores.remove(port);
      try {
        dstoreInfo.getSocket().close();
      } catch (IOException ex) {
        System.err.println("Error closing Dstore socket: " + ex.getMessage());
      }

      // Remove this Dstore from all files
      for (String filename : fileIndex.getCompleteFiles()) {
        fileIndex.removeDstoreFromFile(filename, port);
      }

      // Trigger rebalance if we still have enough Dstores
      if (connectedDstores.size() >= replicationFactor) {
        executorService.submit(this::performRebalance);
      }
    }
  }

  private void handleClientRequest(Socket socket, String firstLine, BufferedReader reader) {
    try {
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);
      processClientMessage(socket, firstLine, reader, writer);
    } catch (IOException e) {
      System.err.println("Error handling client request: " + e.getMessage());
      try {
        socket.close();
      } catch (IOException ex) {
        System.err.println("Error closing client socket: " + ex.getMessage());
      }
    }
  }

  private void processClientMessage(Socket socket, String message, BufferedReader reader, PrintWriter writer) {
    synchronized (rebalanceLock) {
      while (rebalanceInProgress) {
        try {
          rebalanceLock.wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }

    if (connectedDstores.size() < replicationFactor) {
      writer.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
      return;
    }

    String[] parts = message.split(" ");
    String command = parts[0];

    switch (command) {
      case Protocol.LIST_TOKEN:
        handleListRequest(writer);
        break;
      case Protocol.STORE_TOKEN:
        if (parts.length >= 3) {
          String filename = parts[1];
          int filesize = Integer.parseInt(parts[2]);
          System.out.println("Handling STORE request for " + filename + " (" + filesize + " bytes)");
          handleStoreRequest(socket, writer, filename, filesize);
        }
        break;
      case Protocol.LOAD_TOKEN:
        if (parts.length >= 2) {
          handleLoadRequest(socket, writer, parts[1]);
        }
        break;
      case Protocol.RELOAD_TOKEN:
        if (parts.length >= 2) {
          handleReloadRequest(socket, writer, parts[1]);
        }
        break;
      case Protocol.REMOVE_TOKEN:
        if (parts.length >= 2) {
          handleRemoveRequest(socket, writer, parts[1]);
        }
        break;
      default:
        System.err.println("Unhandled client message: " + message);
    }
  }

  private void handleListRequest(PrintWriter writer) {
    List<String> files = fileIndex.getCompleteFiles();
    StringBuilder response = new StringBuilder(Protocol.LIST_TOKEN);

    for (String filename : files) {
      response.append(" ").append(filename);
    }

    writer.println(response.toString());
  }

  private void handleStoreRequest(Socket socket, PrintWriter writer, String filename, int filesize) {
    System.out.println("Handling STORE request for " + filename);

    if (fileIndex.fileExists(filename)) {
      writer.println(Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN);
      System.out.println("File " + filename + " already exists, sending error");
      return;
    }

    fileIndex.addFile(filename, filesize);

    // Select Dstores for storage
    List<Integer> selectedDstores = selectDstoresForStorage(filesize);

    if (selectedDstores.size() < replicationFactor) {
      fileIndex.removeFile(filename);
      writer.println(Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN);
      System.out.println("Not enough Dstores available, sending error");
      return;
    }

    // Build the STORE_TO response
    StringBuilder response = new StringBuilder(Protocol.STORE_TO_TOKEN);
    for (int port : selectedDstores) {
      response.append(" ").append(port);
      fileIndex.addDstoreForFile(filename, port);
    }

    System.out.println("Sending to client: " + response.toString());
    writer.println(response.toString());
    writer.flush(); // Important to flush the buffer

    // Set up for waiting for ACKs
    String operationId = "store:" + filename;
    CountDownLatch latch = new CountDownLatch(replicationFactor);
    operationLatches.put(operationId, latch);
    acknowledgedDstores.put(operationId, ConcurrentHashMap.newKeySet());

    // Wait for ACKs in a separate thread
    // This is in the handleStoreRequest method in Controller.java, near the end
// Make sure we're correctly handling the STORE_COMPLETE message:

    executorService.submit(() -> {
      try {
        System.out.println("Waiting for " + replicationFactor + " STORE_ACK messages for " + filename);
        boolean completed = latch.await(timeout, TimeUnit.MILLISECONDS);

        Set<Integer> acks = acknowledgedDstores.getOrDefault(operationId, Collections.emptySet());
        System.out.println("Received " + acks.size() + "/" + replicationFactor + " STORE_ACK messages for " + filename);

        if (completed && acks.size() >= replicationFactor) {
          fileIndex.markStoreComplete(filename);
          System.out.println("Sending STORE_COMPLETE to client for " + filename);

          try {
            // Make sure the socket is still open
            if (!socket.isClosed() && socket.isConnected()) {
              PrintWriter clientWriter = new PrintWriter(socket.getOutputStream(), true);
              clientWriter.println(Protocol.STORE_COMPLETE_TOKEN);
              System.out.println("STORE_COMPLETE sent to client");
            } else {
              System.err.println("Socket closed or disconnected, cannot send STORE_COMPLETE");
            }
          } catch (IOException e) {
            System.err.println("Error sending STORE_COMPLETE: " + e.getMessage());
            e.printStackTrace();
          }
        } else {
          // Not enough ACKs received within timeout
          System.out.println("Did not receive enough STORE_ACK messages for " + filename);
          fileIndex.removeFile(filename);
        }
      } catch (Exception e) {
        System.err.println("Error in STORE_ACK processing: " + e.getMessage());
        e.printStackTrace();
      } finally {
        operationLatches.remove(operationId);
        acknowledgedDstores.remove(operationId);
      }
    });
  }

  private void handleLoadRequest(Socket socket, PrintWriter writer, String filename) {
    if (!fileIndex.fileExists(filename) ||
        fileIndex.getFileState(filename) != FileIndex.FileState.STORE_COMPLETE) {
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
      return;
    }

    Set<Integer> dstores = fileIndex.getDstoresForFile(filename);
    if (dstores.isEmpty()) {
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
      return;
    }

    int filesize = fileIndex.getFileSize(filename);
    String clientId = String.valueOf(socket.hashCode());

    // Track which Dstores have been used for load balancing
    loadBalanceTracker.putIfAbsent(clientId, new HashSet<>());
    Set<Integer> usedDstores = loadBalanceTracker.get(clientId);

    // Select a Dstore that hasn't been used yet
    int selectedDstore = -1;
    for (int dstore : dstores) {
      if (!usedDstores.contains(dstore)) {
        selectedDstore = dstore;
        usedDstores.add(dstore);
        break;
      }
    }

    if (selectedDstore == -1 && !dstores.isEmpty()) {
      // If all Dstores have been used, select any available one
      selectedDstore = dstores.iterator().next();
    }

    if (selectedDstore != -1) {
      writer.println(Protocol.LOAD_FROM_TOKEN + " " + selectedDstore + " " + filesize);
    } else {
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
    }
  }

  private void handleReloadRequest(Socket socket, PrintWriter writer, String filename) {
    if (!fileIndex.fileExists(filename) ||
        fileIndex.getFileState(filename) != FileIndex.FileState.STORE_COMPLETE) {
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
      return;
    }

    int filesize = fileIndex.getFileSize(filename);
    Set<Integer> dstores = fileIndex.getDstoresForFile(filename);
    String clientId = String.valueOf(socket.hashCode());

    // Track which Dstores have been tried
    loadBalanceTracker.putIfAbsent(clientId, new HashSet<>());
    Set<Integer> usedDstores = loadBalanceTracker.get(clientId);

    // Find an untried Dstore
    int selectedDstore = -1;
    for (int dstore : dstores) {
      if (!usedDstores.contains(dstore)) {
        selectedDstore = dstore;
        usedDstores.add(dstore);
        break;
      }
    }

    if (selectedDstore != -1) {
      writer.println(Protocol.LOAD_FROM_TOKEN + " " + selectedDstore + " " + filesize);
    } else if (usedDstores.size() >= dstores.size()) {
      // We've tried all available Dstores
      writer.println(Protocol.ERROR_LOAD_TOKEN);
    } else {
      // Should never happen, but just in case
      writer.println(Protocol.ERROR_LOAD_TOKEN);
    }
  }

  private void handleRemoveRequest(Socket socket, PrintWriter writer, String filename) {
    if (!fileIndex.fileExists(filename) ||
        fileIndex.getFileState(filename) != FileIndex.FileState.STORE_COMPLETE) {
      writer.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN);
      return;
    }

    fileIndex.startFileRemoval(filename);

    Set<Integer> dstores = fileIndex.getDstoresForFile(filename);
    if (dstores.isEmpty()) {
      fileIndex.removeFile(filename);
      writer.println(Protocol.REMOVE_COMPLETE_TOKEN);
      return;
    }

    // Send REMOVE to all Dstores
    for (int port : dstores) {
      DstoreInfo dstore = connectedDstores.get(port);
      if (dstore != null) {
        try {
          dstore.getWriter().println(Protocol.REMOVE_TOKEN + " " + filename);
        } catch (Exception e) {
          // Dstore connection issue
          System.err.println("Error sending REMOVE to Dstore " + port + ": " + e.getMessage());
        }
      }
    }

    // Set up for tracking ACKs
    String operationId = "remove:" + filename;
    CountDownLatch latch = new CountDownLatch(dstores.size());
    operationLatches.put(operationId, latch);
    acknowledgedDstores.put(operationId, ConcurrentHashMap.newKeySet());
    // Wait for ACKs or timeout
    executorService.submit(() -> {
      try {
        boolean completed = latch.await(timeout, TimeUnit.MILLISECONDS);

        // Always send REMOVE_COMPLETE to client
        try {
          PrintWriter clientWriter = new PrintWriter(socket.getOutputStream(), true);
          clientWriter.println(Protocol.REMOVE_COMPLETE_TOKEN);
        } catch (IOException e) {
          System.err.println("Error sending REMOVE_COMPLETE: " + e.getMessage());
        }

        // If all Dstores acknowledged, remove the file from index
        if (completed && acknowledgedDstores.getOrDefault(operationId, Collections.emptySet()).size() >= dstores.size()) {
          fileIndex.removeFile(filename);
        }
        // If not all ACKs received, file stays in "remove in progress" state for future rebalance
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      } finally {
        operationLatches.remove(operationId);
        acknowledgedDstores.remove(operationId);
      }
    });
  }

  private void handleDstoreMessage(int port, String message) {
    String[] parts = message.split(" ");
    String command = parts[0];

    switch (command) {
      case Protocol.STORE_ACK_TOKEN:
        if (parts.length >= 2) {
          String filename = parts[1];
          System.out.println("Received STORE_ACK from port " + port + " for file " + filename);
          handleStoreAck(filename, port);
        }
        break;
      case Protocol.REMOVE_ACK_TOKEN:
      case Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN:
        if (parts.length >= 2) {
          String filename = parts[1];
          handleRemoveAck(filename, port);
        }
        break;
      case Protocol.LIST_TOKEN:
        handleListResponse(port, parts);
        break;
      case Protocol.REBALANCE_COMPLETE_TOKEN:
        handleRebalanceComplete(port);
        break;
      default:
        System.out.println("Unhandled Dstore message: " + message);
    }
  }

  private void handleStoreAck(String filename, int port) {
    String operationId = "store:" + filename;
    CountDownLatch latch = operationLatches.get(operationId);
    Set<Integer> acks = acknowledgedDstores.get(operationId);

    System.out.println("Processing STORE_ACK for " + filename + " from port " + port);

    if (latch != null && acks != null) {
      boolean added = acks.add(port);
      System.out.println("Added port " + port + " to acknowledged ports for " + filename + ": " + added);
      System.out.println("Current count: " + acks.size() + "/" + replicationFactor);
      latch.countDown();
      System.out.println("Latch count now: " + latch.getCount());
    } else {
      System.out.println("Latch or acks set is null for " + filename);
    }
  }

  private void handleRemoveAck(String filename, int port) {
    // Remove the file from this Dstore in the index
    fileIndex.removeDstoreFromFile(filename, port);

    String operationId = "remove:" + filename;
    CountDownLatch latch = operationLatches.get(operationId);
    Set<Integer> acks = acknowledgedDstores.get(operationId);

    if (latch != null && acks != null) {
      acks.add(port);
      latch.countDown();
    }
  }

  private void handleListResponse(int port, String[] parts) {
    Set<String> files = new HashSet<>();
    for (int i = 1; i < parts.length; i++) {
      files.add(parts[i]);
    }

    // Update our knowledge of what files this Dstore has
    for (String file : fileIndex.getCompleteFiles()) {
      if (files.contains(file)) {
        fileIndex.addDstoreForFile(file, port);
      } else {
        fileIndex.removeDstoreFromFile(file, port);
      }
    }
  }

  private void handleRebalanceComplete(int port) {
    System.out.println("Dstore " + port + " completed rebalance");
  }

  private synchronized void performRebalance() {
    if (connectedDstores.size() < replicationFactor) {
      System.out.println("Not enough Dstores for rebalancing");
      return;
    }

    synchronized (rebalanceLock) {
      if (rebalanceInProgress) {
        return;
      }
      rebalanceInProgress = true;
    }

    try {
      System.out.println("Starting rebalance operation");

      // Map to store which files each Dstore has
      Map<Integer, Set<String>> dstoreFiles = new ConcurrentHashMap<>();

      // 1. Request LIST from each Dstore
      CountDownLatch listLatch = new CountDownLatch(connectedDstores.size());

      for (Map.Entry<Integer, DstoreInfo> entry : connectedDstores.entrySet()) {
        int dstorePort = entry.getKey();
        dstoreFiles.put(dstorePort, new HashSet<>());

        try {
          entry.getValue().getWriter().println(Protocol.LIST_TOKEN);
        } catch (Exception e) {
          System.err.println("Error sending LIST to Dstore " + dstorePort + ": " + e.getMessage());
          listLatch.countDown();
        }
      }

      // Wait for responses or timeout
      try {
        listLatch.await(timeout, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }

      // 2. Calculate target distribution
      int totalDstores = connectedDstores.size();
      int totalFiles = fileIndex.getCompleteFiles().size();
      int minFilesPerDstore = (replicationFactor * totalFiles) / totalDstores;
      int maxFilesPerDstore = (int) Math.ceil((double)(replicationFactor * totalFiles) / totalDstores);

      // 3. Calculate file movements
      Map<Integer, List<String>> filesToSend = new HashMap<>();
      Map<Integer, List<String>> filesToRemove = new HashMap<>();

      for (int port : connectedDstores.keySet()) {
        filesToSend.put(port, new ArrayList<>());
        filesToRemove.put(port, new ArrayList<>());
      }

      // For each file, ensure R replicas exist and are properly distributed
      for (String filename : fileIndex.getCompleteFiles()) {
        Set<Integer> currentDstores = fileIndex.getDstoresForFile(filename);

        // If file has fewer than R replicas, add more
        if (currentDstores.size() < replicationFactor) {
          int neededReplicas = replicationFactor - currentDstores.size();
          List<Integer> candidateDstores = new ArrayList<>();

          for (int port : connectedDstores.keySet()) {
            if (!currentDstores.contains(port)) {
              candidateDstores.add(port);
            }
          }

          // Sort candidate Dstores by current load
          candidateDstores.sort((p1, p2) -> {
            int size1 = dstoreFiles.getOrDefault(p1, Collections.emptySet()).size();
            int size2 = dstoreFiles.getOrDefault(p2, Collections.emptySet()).size();
            return Integer.compare(size1, size2);
          });

          // Select source Dstore with the file
          if (!currentDstores.isEmpty()) {
            int sourcePort = currentDstores.iterator().next();

            // Add file movements
            for (int i = 0; i < neededReplicas && i < candidateDstores.size(); i++) {
              int targetPort = candidateDstores.get(i);
              filesToSend.get(sourcePort).add(filename + " " + targetPort);
            }
          }
        }
        // If file has more than R replicas, remove excess
        else if (currentDstores.size() > replicationFactor) {
          int excessReplicas = currentDstores.size() - replicationFactor;
          List<Integer> dstoreList = new ArrayList<>(currentDstores);

          // Sort by load (descending)
          dstoreList.sort((p1, p2) -> {
            int size1 = dstoreFiles.getOrDefault(p1, Collections.emptySet()).size();
            int size2 = dstoreFiles.getOrDefault(p2, Collections.emptySet()).size();
            return Integer.compare(size2, size1);
          });

          // Remove from most loaded Dstores
          for (int i = 0; i < excessReplicas; i++) {
            int port = dstoreList.get(i);
            filesToRemove.get(port).add(filename);
          }
        }
      }

      // 4. Send rebalance commands to each Dstore
      CountDownLatch rebalanceLatch = new CountDownLatch(connectedDstores.size());

      for (int port : connectedDstores.keySet()) {
        DstoreInfo dstore = connectedDstores.get(port);
        List<String> toSend = filesToSend.get(port);
        List<String> toRemove = filesToRemove.get(port);

        StringBuilder command = new StringBuilder(Protocol.REBALANCE_TOKEN + " ");

        // Add files to send
        command.append(toSend.size());

        for (String sendInfo : toSend) {
          String[] parts = sendInfo.split(" ");
          String filename = parts[0];
          String targetPort = parts[1];

          command.append(" ").append(filename)
              .append(" 1 ") // Number of target Dstores
              .append(targetPort);
        }

        // Add files to remove
        command.append(" ").append(toRemove.size());

        for (String filename : toRemove) {
          command.append(" ").append(filename);
        }

        try {
          dstore.getWriter().println(command.toString());
        } catch (Exception e) {
          System.err.println("Error sending REBALANCE to Dstore " + port + ": " + e.getMessage());
          rebalanceLatch.countDown();
        }
      }

      // Wait for all Dstores to complete rebalance or timeout
      try {
        rebalanceLatch.await(timeout * 3, TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }

      System.out.println("Rebalance operation completed");

    } catch (Exception e) {
      System.err.println("Error during rebalance: " + e.getMessage());
    } finally {
      synchronized (rebalanceLock) {
        rebalanceInProgress = false;
        rebalanceLock.notifyAll();
      }
    }
  }

  private List<Integer> selectDstoresForStorage(int filesize) {
    List<Integer> availableDstores = new ArrayList<>(connectedDstores.keySet());

    if (availableDstores.size() < replicationFactor) {
      return Collections.emptyList();
    }

    // Sort Dstores by number of files they store (load balancing)
    Map<Integer, Integer> dstoreLoads = new HashMap<>();

    for (int port : availableDstores) {
      int fileCount = 0;
      for (String filename : fileIndex.getCompleteFiles()) {
        Set<Integer> dstores = fileIndex.getDstoresForFile(filename);
        if (dstores.contains(port)) {
          fileCount++;
        }
      }
      dstoreLoads.put(port, fileCount);
    }

    availableDstores.sort(Comparator.comparing(dstoreLoads::get));

    // Return the R least loaded Dstores
    return availableDstores.subList(0, replicationFactor);
  }

  class DstoreInfo {
    private final int port;
    private final Socket socket;
    private final PrintWriter writer;
    private final BufferedReader reader;

    public DstoreInfo(int port, Socket socket) throws IOException {
      this.port = port;
      this.socket = socket;
      this.writer = new PrintWriter(socket.getOutputStream(), true);
      this.reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
    }

    public Socket getSocket() {
      return socket;
    }

    public PrintWriter getWriter() {
      return writer;
    }

    public BufferedReader getReader() {
      return reader;
    }
  }
}