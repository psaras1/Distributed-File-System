import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Controller {
  private final int port;
  private final int replicationFactor;
  private final int timeout; // in milliseconds
  private final int rebalancePeriod; // in seconds

  // Data structures for tracking Dstores and files
  private final List<Integer> dstorePorts = Collections.synchronizedList(new ArrayList<>());
  private final Map<Integer, Socket> dstoreConnections = Collections.synchronizedMap(new HashMap<>());

  // File index and metadata
  private final Map<String, List<Integer>> fileIndex = Collections.synchronizedMap(new HashMap<>());
  private final Map<String, Long> fileSizes = Collections.synchronizedMap(new HashMap<>());
  private final Map<String, FileState> fileStates = Collections.synchronizedMap(new HashMap<>());

  // Ongoing operations tracking
  private final Map<String, StoreOperation> storeOperations = Collections.synchronizedMap(new HashMap<>());
  private final Map<String, RemoveOperation> removeOperations = Collections.synchronizedMap(new HashMap<>());
  private final Map<Socket, ReloadState> reloadStates = Collections.synchronizedMap(new HashMap<>());

  // Rebalance state
  private final AtomicBoolean rebalanceInProgress = new AtomicBoolean(false);
  private final List<Integer> rebalancingDstores = Collections.synchronizedList(new ArrayList<>());
  private final ConcurrentHashMap<Integer, List<String>> dstoreFiles = new ConcurrentHashMap<>();
  private final AtomicInteger rebalanceCompletedCount = new AtomicInteger(0);

  public Controller(int port, int replicationFactor, int timeout, int rebalancePeriod) {
    this.port = port;
    this.replicationFactor = replicationFactor;
    this.timeout = timeout;
    this.rebalancePeriod = rebalancePeriod;

    try {
      ControllerLogger.init(Loggert.LoggingType.ON_FILE_AND_TERMINAL);
    } catch (IOException e) {
      System.err.println("Failed to initialize logger: " + e.getMessage());
    }
  }

  public void start() {
    // Start rebalance scheduler
    scheduleRebalance();

    // Start server socket to accept connections
    try (ServerSocket serverSocket = new ServerSocket(port)) {
      System.out.println("Controller started on port " + port);

      while (true) {
        Socket clientSocket = serverSocket.accept();
        new Thread(() -> handleConnection(clientSocket)).start();
      }
    } catch (IOException e) {
      System.err.println("Error starting controller: " + e.getMessage());
    }
  }

  private void scheduleRebalance() {
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    scheduler.scheduleAtFixedRate(() -> {
      if (dstorePorts.size() >= replicationFactor && !rebalanceInProgress.get()) {
        rebalanceInProgress.set(true);
        performRebalance();
      }
    }, rebalancePeriod, rebalancePeriod, TimeUnit.SECONDS);
  }

  private void handleConnection(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));

      // Read the first message to determine if it's a client or Dstore
      String message = reader.readLine();
      if (message == null) {
        socket.close();
        return;
      }

      ControllerLogger.getInstance().messageReceived(socket, message);

      // Parse the message
      String[] parts = message.split(" ");
      String command = parts[0];

      // Check if it's a Dstore joining
      if (command.equals(Protocol.JOIN_TOKEN)) {
        handleJoinRequest(socket, parts);
        // Handle Dstore messages in separate thread
        new Thread(() -> handleDstoreMessages(socket)).start();
      } else {
        // Handle client request
        handleClientRequest(socket, message);
      }
    } catch (IOException e) {
      try {
        socket.close();
      } catch (IOException ex) {
        // Ignore
      }
    }
  }

  private void handleDstoreMessages(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      String message;
      while ((message = reader.readLine()) != null) {
        ControllerLogger.getInstance().messageReceived(socket, message);
        processDstoreMessage(socket, message);
      }
    } catch (IOException e) {
      // Socket connection lost
      handleDstoreDisconnection(socket);
    }
  }

  private void processDstoreMessage(Socket socket, String message) {
    String[] parts = message.split(" ");
    String command = parts[0];

    if (command.equals(Protocol.STORE_ACK_TOKEN)) {
      String filename = parts[1];
      handleStoreAck(filename, getDstorePort(socket));
    } else if (command.equals(Protocol.REMOVE_ACK_TOKEN)) {
      String filename = parts[1];
      handleRemoveAck(filename, getDstorePort(socket));
    } else if (command.equals(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN)) {
      String filename = parts[1];
      handleErrorFileDoesNotExist(filename, getDstorePort(socket));
    } else if (command.equals(Protocol.LIST_TOKEN)) {
      handleDstoreList(socket, message);
    } else if (command.equals(Protocol.REBALANCE_COMPLETE_TOKEN)) {
      handleRebalanceComplete(getDstorePort(socket));
    }
  }

  private void handleJoinRequest(Socket socket, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Invalid JOIN message format");
      return;
    }

    try {
      int dstorePort = Integer.parseInt(parts[1]);

      synchronized (dstorePorts) {
        if (!dstorePorts.contains(dstorePort)) {
          dstorePorts.add(dstorePort);
          dstoreConnections.put(dstorePort, socket);
          ControllerLogger.getInstance().dstoreJoined(socket, dstorePort);

          // Trigger rebalance if we now have enough Dstores
          if (dstorePorts.size() == replicationFactor && !fileIndex.isEmpty()) {
            new Thread(this::performRebalance).start();
          }
        }
      }
    } catch (NumberFormatException e) {
      System.err.println("Invalid port number in JOIN message");
    }
  }

  private void handleClientRequest(Socket socket, String message) {
    try {
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);
      String[] parts = message.split(" ");
      String command = parts[0];

      // Wait if rebalance is in progress
      while (rebalanceInProgress.get()) {
        Thread.sleep(100);
      }

      // Check if we have enough Dstores for most operations
      if (!command.equals(Protocol.LIST_TOKEN) && dstorePorts.size() < replicationFactor) {
        String response = Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(socket, response);
        return;
      }

      if (command.equals(Protocol.STORE_TOKEN)) {
        handleStoreRequest(socket, writer, parts);
      } else if (command.equals(Protocol.LOAD_TOKEN)) {
        handleLoadRequest(socket, writer, parts);
      } else if (command.equals(Protocol.RELOAD_TOKEN)) {
        handleReloadRequest(socket, writer, parts);
      } else if (command.equals(Protocol.LIST_TOKEN)) {
        handleListRequest(socket, writer);
      } else if (command.equals(Protocol.REMOVE_TOKEN)) {
        handleRemoveRequest(socket, writer, parts);
      }
    } catch (IOException | InterruptedException e) {
      System.err.println("Error handling client request: " + e.getMessage());
    }
  }

  private void handleStoreRequest(Socket socket, PrintWriter writer, String[] parts) {
    if (parts.length != 3) {
      System.err.println("Invalid STORE message format");
      return;
    }

    String filename = parts[1];
    long filesize;

    try {
      filesize = Long.parseLong(parts[2]);
    } catch (NumberFormatException e) {
      System.err.println("Invalid filesize in STORE message");
      return;
    }

    // Check if file already exists
    synchronized (fileIndex) {
      if (fileIndex.containsKey(filename) || fileStates.containsKey(filename)) {
        String response = Protocol.ERROR_FILE_ALREADY_EXISTS_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(socket, response);
        return;
      }

      // Mark file as "store in progress"
      fileStates.put(filename, FileState.STORE_IN_PROGRESS);
    }

    // Select R Dstores with least files
    List<Integer> selectedDstores = selectDstoresForStore();

    // Create store operation
    StoreOperation storeOp = new StoreOperation(socket, filename, filesize, selectedDstores);
    storeOperations.put(filename, storeOp);

    // Send STORE_TO message to client
    StringBuilder dstoreList = new StringBuilder();
    for (int dstore : selectedDstores) {
      dstoreList.append(dstore).append(" ");
    }

    String response = Protocol.STORE_TO_TOKEN + " " + dstoreList.toString().trim();
    writer.println(response);
    ControllerLogger.getInstance().messageSent(socket, response);

    // Set timeout for store operation
    scheduleStoreTimeout(filename);
  }

  private void handleStoreAck(String filename, int dstorePort) {
    StoreOperation storeOp = storeOperations.get(filename);
    if (storeOp == null) {
      return; // Store operation no longer exists
    }

    storeOp.addAck(dstorePort);

    // Check if we've received all expected ACKs
    if (storeOp.isComplete()) {
      // Update file index and state
      synchronized (fileIndex) {
        fileIndex.put(filename, new ArrayList<>(storeOp.getSelectedDstores()));
        fileSizes.put(filename, storeOp.getFilesize());
        fileStates.put(filename, FileState.STORE_COMPLETE);
      }

      // Send STORE_COMPLETE to client
      try {
        PrintWriter writer = new PrintWriter(storeOp.getClientSocket().getOutputStream(), true);
        String response = Protocol.STORE_COMPLETE_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(storeOp.getClientSocket(), response);
      } catch (IOException e) {
        System.err.println("Error sending STORE_COMPLETE: " + e.getMessage());
      }

      // Remove the operation
      storeOperations.remove(filename);
    }
  }

  private void scheduleStoreTimeout(String filename) {
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    scheduler.schedule(() -> {
      StoreOperation storeOp = storeOperations.get(filename);
      if (storeOp != null && !storeOp.isComplete()) {
        // Timeout occurred, remove operation and file state
        storeOperations.remove(filename);
        fileStates.remove(filename);
        System.err.println("Store operation timeout for file: " + filename);
      }
    }, timeout, TimeUnit.MILLISECONDS);
  }

  private void handleLoadRequest(Socket socket, PrintWriter writer, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Invalid LOAD message format");
      return;
    }

    String filename = parts[1];

    // Check if file exists and is in "store complete" state
    synchronized (fileIndex) {
      if (!fileIndex.containsKey(filename) ||
          fileStates.getOrDefault(filename, FileState.NONE) != FileState.STORE_COMPLETE) {
        String response = Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(socket, response);
        return;
      }

      // Select a Dstore to load from
      List<Integer> availableDstores = fileIndex.get(filename);
      int selectedDstore = availableDstores.get(0); // Simple selection strategy

      // Create reload state to track remaining Dstores if needed
      List<Integer> remainingDstores = new ArrayList<>(availableDstores);
      remainingDstores.remove(Integer.valueOf(selectedDstore));
      reloadStates.put(socket, new ReloadState(filename, remainingDstores));

      // Send LOAD_FROM message to client
      long filesize = fileSizes.get(filename);
      String response = Protocol.LOAD_FROM_TOKEN + " " + selectedDstore + " " + filesize;
      writer.println(response);
      ControllerLogger.getInstance().messageSent(socket, response);
    }
  }

  private void handleReloadRequest(Socket socket, PrintWriter writer, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Invalid RELOAD message format");
      return;
    }

    String filename = parts[1];
    ReloadState reloadState = reloadStates.get(socket);

    if (reloadState == null || !reloadState.getFilename().equals(filename)) {
      System.err.println("No valid reload state for file: " + filename);
      return;
    }

    List<Integer> remainingDstores = reloadState.getRemainingDstores();

    if (remainingDstores.isEmpty()) {
      // No more Dstores to try, send error
      String response = Protocol.ERROR_LOAD_TOKEN;
      writer.println(response);
      ControllerLogger.getInstance().messageSent(socket, response);
      reloadStates.remove(socket);
    } else {
      // Try next Dstore
      int nextDstore = remainingDstores.remove(0);
      long filesize = fileSizes.get(filename);
      String response = Protocol.LOAD_FROM_TOKEN + " " + nextDstore + " " + filesize;
      writer.println(response);
      ControllerLogger.getInstance().messageSent(socket, response);
    }
  }

  private void handleListRequest(Socket socket, PrintWriter writer) {
    if (dstorePorts.size() < replicationFactor) {
      String response = Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN;
      writer.println(response);
      ControllerLogger.getInstance().messageSent(socket, response);
      return;
    }

    // Get list of files in "store complete" state
    List<String> completeFiles = new ArrayList<>();
    synchronized (fileIndex) {
      for (String filename : fileIndex.keySet()) {
        if (fileStates.getOrDefault(filename, FileState.NONE) == FileState.STORE_COMPLETE) {
          completeFiles.add(filename);
        }
      }
    }

    // Send LIST response
    StringBuilder fileList = new StringBuilder(Protocol.LIST_TOKEN);
    if (!completeFiles.isEmpty()) {
      fileList.append(" ");
      for (String filename : completeFiles) {
        fileList.append(filename).append(" ");
      }
    }

    String response = fileList.toString().trim();
    writer.println(response);
    ControllerLogger.getInstance().messageSent(socket, response);
  }

  private void handleRemoveRequest(Socket socket, PrintWriter writer, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Invalid REMOVE message format");
      return;
    }

    String filename = parts[1];

    // Check if file exists and is in "store complete" state
    synchronized (fileIndex) {
      if (!fileIndex.containsKey(filename) ||
          fileStates.getOrDefault(filename, FileState.NONE) != FileState.STORE_COMPLETE) {
        String response = Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(socket, response);
        return;
      }

      // Mark file as "remove in progress"
      fileStates.put(filename, FileState.REMOVE_IN_PROGRESS);

      // Create remove operation
      List<Integer> dstoresToRemove = new ArrayList<>(fileIndex.get(filename));
      RemoveOperation removeOp = new RemoveOperation(socket, filename, dstoresToRemove);
      removeOperations.put(filename, removeOp);

      // Send REMOVE to all Dstores that have the file
      for (int dstorePort : dstoresToRemove) {
        sendRemoveRequest(dstorePort, filename);
      }

      // Set timeout for remove operation
      scheduleRemoveTimeout(filename);
    }
  }

  private void sendRemoveRequest(int dstorePort, String filename) {
    Socket dstoreSocket = dstoreConnections.get(dstorePort);
    if (dstoreSocket == null) {
      System.err.println("No socket for Dstore port: " + dstorePort);
      return;
    }

    try {
      PrintWriter writer = new PrintWriter(dstoreSocket.getOutputStream(), true);
      String message = Protocol.REMOVE_TOKEN + " " + filename;
      writer.println(message);
      ControllerLogger.getInstance().messageSent(dstoreSocket, message);
    } catch (IOException e) {
      System.err.println("Error sending REMOVE to Dstore: " + e.getMessage());
    }
  }

  private void handleRemoveAck(String filename, int dstorePort) {
    RemoveOperation removeOp = removeOperations.get(filename);
    if (removeOp == null) {
      return; // Remove operation no longer exists
    }

    removeOp.addAck(dstorePort);

    // Check if we've received all expected ACKs
    if (removeOp.isComplete()) {
      // Update file index and state
      synchronized (fileIndex) {
        fileIndex.remove(filename);
        fileSizes.remove(filename);
        fileStates.remove(filename);
      }

      // Send REMOVE_COMPLETE to client
      try {
        PrintWriter writer = new PrintWriter(removeOp.getClientSocket().getOutputStream(), true);
        String response = Protocol.REMOVE_COMPLETE_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(removeOp.getClientSocket(), response);
      } catch (IOException e) {
        System.err.println("Error sending REMOVE_COMPLETE: " + e.getMessage());
      }

      // Remove the operation
      removeOperations.remove(filename);
    }
  }

  private void handleErrorFileDoesNotExist(String filename, int dstorePort) {
    // For remove operations, treat this as a successful removal
    handleRemoveAck(filename, dstorePort);
  }

  private void scheduleRemoveTimeout(String filename) {
    ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    scheduler.schedule(() -> {
      RemoveOperation removeOp = removeOperations.get(filename);
      if (removeOp != null && !removeOp.isComplete()) {
        System.err.println("Remove operation timeout for file: " + filename);
        // The remove operation will stay in progress until a rebalance operation
      }
    }, timeout, TimeUnit.MILLISECONDS);
  }

  private void performRebalance() {
    System.out.println("Starting rebalance operation");

    // Make sure we're not in the middle of any store/remove operation
    while (storeOperations.size() > 0 || removeOperations.size() > 0) {
      try {
        Thread.sleep(100);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }

    synchronized (dstorePorts) {
      if (dstorePorts.size() < replicationFactor) {
        rebalanceInProgress.set(false);
        return;
      }

      // Step 1: Ask each Dstore for its list of files
      rebalancingDstores.clear();
      rebalancingDstores.addAll(dstorePorts);
      dstoreFiles.clear();
      rebalanceCompletedCount.set(0);

      for (int dstorePort : dstorePorts) {
        sendListRequest(dstorePort);
      }

      // Wait for all LIST responses or timeout
      long startTime = System.currentTimeMillis();
      while (dstoreFiles.size() < dstorePorts.size() &&
          System.currentTimeMillis() - startTime < timeout) {
        try {
          Thread.sleep(100);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          rebalanceInProgress.set(false);
          return;
        }
      }

      // If not all Dstores responded, remove them from consideration
      List<Integer> unresponsiveDstores = new ArrayList<>(rebalancingDstores);
      unresponsiveDstores.removeAll(dstoreFiles.keySet());

      for (int dstorePort : unresponsiveDstores) {
        handleDstoreDisconnection(dstoreConnections.get(dstorePort));
      }

      // Step 2 & 3: Calculate rebalance operations and send commands
      if (dstoreFiles.size() >= replicationFactor) {
        calculateAndSendRebalanceCommands();

        // Wait for REBALANCE_COMPLETE or timeout
        startTime = System.currentTimeMillis();
        while (rebalanceCompletedCount.get() < dstoreFiles.size() &&
            System.currentTimeMillis() - startTime < timeout) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }

      // Clean up and finish
      rebalanceInProgress.set(false);
      System.out.println("Rebalance operation completed");
    }
  }

  private void sendListRequest(int dstorePort) {
    Socket dstoreSocket = dstoreConnections.get(dstorePort);
    if (dstoreSocket == null) {
      return;
    }

    try {
      PrintWriter writer = new PrintWriter(dstoreSocket.getOutputStream(), true);
      String message = Protocol.LIST_TOKEN;
      writer.println(message);
      ControllerLogger.getInstance().messageSent(dstoreSocket, message);
    } catch (IOException e) {
      System.err.println("Error sending LIST to Dstore: " + e.getMessage());
    }
  }

  private void handleDstoreList(Socket socket, String message) {
    int dstorePort = getDstorePort(socket);
    String[] parts = message.split(" ");

    List<String> files = new ArrayList<>();
    for (int i = 1; i < parts.length; i++) {
      files.add(parts[i]);
    }

    dstoreFiles.put(dstorePort, files);
  }

  private void calculateAndSendRebalanceCommands() {
    // Step 1: Build current file allocation
    Map<String, List<Integer>> currentAllocation = new HashMap<>();

    for (Map.Entry<Integer, List<String>> entry : dstoreFiles.entrySet()) {
      int dstorePort = entry.getKey();
      List<String> files = entry.getValue();

      for (String file : files) {
        if (!currentAllocation.containsKey(file)) {
          currentAllocation.put(file, new ArrayList<>());
        }
        currentAllocation.get(file).add(dstorePort);
      }
    }

    // Step 2: Update the file index based on current allocation
    synchronized (fileIndex) {
      // Remove files that no longer exist on any Dstore
      fileIndex.keySet().retainAll(currentAllocation.keySet());

      // Update file allocations
      for (Map.Entry<String, List<Integer>> entry : currentAllocation.entrySet()) {
        String file = entry.getKey();
        List<Integer> dstores = entry.getValue();

        if (fileIndex.containsKey(file)) {
          fileIndex.put(file, dstores);
        } else if (fileStates.getOrDefault(file, FileState.NONE) == FileState.NONE) {
          // This is a file on Dstores that's not in our index - remove it
          for (int dstorePort : dstores) {
            sendRemoveRequest(dstorePort, file);
          }
        }
      }
    }

    // Step 3: Calculate target allocation for even distribution
    Map<String, List<Integer>> targetAllocation = calculateTargetAllocation(currentAllocation);

    // Step 4: Calculate rebalance operations for each Dstore
    Map<Integer, RebalanceCommand> rebalanceCommands = new HashMap<>();

    for (int dstorePort : dstoreFiles.keySet()) {
      rebalanceCommands.put(dstorePort, new RebalanceCommand());
    }

    // Calculate files to send
    for (Map.Entry<String, List<Integer>> entry : targetAllocation.entrySet()) {
      String file = entry.getKey();
      List<Integer> targetDstores = entry.getValue();
      List<Integer> currentDstores = currentAllocation.getOrDefault(file, new ArrayList<>());

      // Identify Dstores that need to receive the file
      List<Integer> dstoresToReceive = new ArrayList<>(targetDstores);
      dstoresToReceive.removeAll(currentDstores);

      // If file needs to be sent to additional Dstores
      if (!dstoresToReceive.isEmpty() && !currentDstores.isEmpty()) {
        // Pick a source Dstore that has the file
        int sourceDstore = currentDstores.get(0);

        // Add to rebalance command
        rebalanceCommands.get(sourceDstore).addFileToSend(file, dstoresToReceive);
      }
    }

    // Calculate files to remove
    for (Map.Entry<Integer, List<String>> entry : dstoreFiles.entrySet()) {
      int dstorePort = entry.getKey();
      List<String> files = entry.getValue();

      for (String file : files) {
        if (targetAllocation.containsKey(file)) {
          List<Integer> targetDstores = targetAllocation.get(file);
          if (!targetDstores.contains(dstorePort)) {
            rebalanceCommands.get(dstorePort).addFileToRemove(file);
          }
        } else {
          // File not in target allocation, should be removed
          rebalanceCommands.get(dstorePort).addFileToRemove(file);
        }
      }
    }

    // Step 5: Send rebalance commands to each Dstore
    for (Map.Entry<Integer, RebalanceCommand> entry : rebalanceCommands.entrySet()) {
      int dstorePort = entry.getKey();
      RebalanceCommand command = entry.getValue();

      sendRebalanceCommand(dstorePort, command);
    }
  }

  private Map<String, List<Integer>> calculateTargetAllocation(Map<String, List<Integer>> currentAllocation) {
    Map<String, List<Integer>> targetAllocation = new HashMap<>();

    // Only include files in "store complete" state
    List<String> completeFiles = new ArrayList<>();
    synchronized (fileIndex) {
      for (String file : currentAllocation.keySet()) {
        if (fileStates.getOrDefault(file, FileState.NONE) == FileState.STORE_COMPLETE) {
          completeFiles.add(file);
        }
      }
    }

    // If no files, return empty allocation
    if (completeFiles.isEmpty()) {
      return targetAllocation;
    }

    // Calculate target number of files per Dstore
    int totalDstores = dstoreFiles.size();
    int totalFiles = completeFiles.size();
    int totalReplicas = totalFiles * replicationFactor;
    int minFilesPerDstore = totalReplicas / totalDstores;
    int remainingFiles = totalReplicas % totalDstores;

    // Assign files to Dstores
    List<Integer> dstorePorts = new ArrayList<>(dstoreFiles.keySet());
    Collections.sort(dstorePorts); // Sort for deterministic allocation

    for (String file : completeFiles) {
      List<Integer> assignedDstores = new ArrayList<>();
      targetAllocation.put(file, assignedDstores);

      // Try to keep existing allocations where possible
      List<Integer> currentDstores = currentAllocation.getOrDefault(file, new ArrayList<>());

      // First, add Dstores that already have the file (up to R)
      for (int dstore : currentDstores) {
        if (assignedDstores.size() < replicationFactor && dstorePorts.contains(dstore)) {
          assignedDstores.add(dstore);
        }
      }

      // Then add more Dstores as needed to reach R replicas
      if (assignedDstores.size() < replicationFactor) {
        // Count files per Dstore for load balancing
        Map<Integer, Integer> filesPerDstore = new HashMap<>();
        for (List<Integer> dstores : targetAllocation.values()) {
          for (int dstore : dstores) {
            filesPerDstore.put(dstore, filesPerDstore.getOrDefault(dstore, 0) + 1);
          }
        }

        // Add Dstores with fewer files
        List<Integer> candidateDstores = new ArrayList<>(dstorePorts);
        candidateDstores.removeAll(assignedDstores);

        // Sort by number of files (ascending)
        candidateDstores.sort(Comparator.comparingInt(d -> filesPerDstore.getOrDefault(d, 0)));

        // Add enough Dstores to reach R replicas
        for (int dstore : candidateDstores) {
          if (assignedDstores.size() < replicationFactor) {
            assignedDstores.add(dstore);
            filesPerDstore.put(dstore, filesPerDstore.getOrDefault(dstore, 0) + 1);
          } else {
            break;
          }
        }
      }
    }

    return targetAllocation;
  }

  private void sendRebalanceCommand(int dstorePort, RebalanceCommand command) {
    Socket dstoreSocket = dstoreConnections.get(dstorePort);
    if (dstoreSocket == null) {
      return;
    }

    try {
      PrintWriter writer = new PrintWriter(dstoreSocket.getOutputStream(), true);
      String message = Protocol.REBALANCE_TOKEN + " " + command.toString();
      writer.println(message);
      ControllerLogger.getInstance().messageSent(dstoreSocket, message);
    } catch (IOException e) {
      System.err.println("Error sending REBALANCE to Dstore: " + e.getMessage());
    }
  }

  private void handleRebalanceComplete(int dstorePort) {
    rebalanceCompletedCount.incrementAndGet();
  }

  private void handleDstoreDisconnection(Socket socket) {
    int dstorePort = getDstorePort(socket);
    if (dstorePort == 0) {
      return; // Not a Dstore or already removed
    }

    synchronized (dstorePorts) {
      dstorePorts.remove(Integer.valueOf(dstorePort));
      dstoreConnections.remove(dstorePort);

      // Update file index - remove files from this Dstore
      synchronized (fileIndex) {
        for (Map.Entry<String, List<Integer>> entry : fileIndex.entrySet()) {
          entry.getValue().remove(Integer.valueOf(dstorePort));
        }

        // Remove files that no longer have enough replicas
        Iterator<Map.Entry<String, List<Integer>>> iterator = fileIndex.entrySet().iterator();
        while (iterator.hasNext()) {
          Map.Entry<String, List<Integer>> entry = iterator.next();
          if (entry.getValue().isEmpty()) {
            iterator.remove();
            fileSizes.remove(entry.getKey());
            fileStates.remove(entry.getKey());
          }
        }
      }

      // If we now have fewer than R Dstores, fail any ongoing operations
      if (dstorePorts.size() < replicationFactor) {
        failAllOperations();
      } else {
        // Trigger rebalance to ensure files have enough replicas
        new Thread(this::performRebalance).start();
      }
    }
  }

  private void failAllOperations() {
    // Fail all store operations
    for (Map.Entry<String, StoreOperation> entry : storeOperations.entrySet()) {
      String filename = entry.getKey();
      StoreOperation storeOp = entry.getValue();

      try {
        PrintWriter writer = new PrintWriter(storeOp.getClientSocket().getOutputStream(), true);
        String response = Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(storeOp.getClientSocket(), response);
      } catch (IOException e) {
        // Ignore
      }

      fileStates.remove(filename);
    }
    storeOperations.clear();

    // Fail all remove operations
    for (Map.Entry<String, RemoveOperation> entry : removeOperations.entrySet()) {
      String filename = entry.getKey();
      RemoveOperation removeOp = entry.getValue();

      try {
        PrintWriter writer = new PrintWriter(removeOp.getClientSocket().getOutputStream(), true);
        String response = Protocol.ERROR_NOT_ENOUGH_DSTORES_TOKEN;
        writer.println(response);
        ControllerLogger.getInstance().messageSent(removeOp.getClientSocket(), response);
      } catch (IOException e) {
        // Ignore
      }

      fileStates.put(filename, FileState.STORE_COMPLETE); // Revert state
    }
    removeOperations.clear();
  }

  private List<Integer> selectDstoresForStore() {
    // Count files per Dstore
    Map<Integer, Integer> filesPerDstore = new HashMap<>();
    for (List<Integer> dstores : fileIndex.values()) {
      for (int dstore : dstores) {
        filesPerDstore.put(dstore, filesPerDstore.getOrDefault(dstore, 0) + 1);
      }
    }

    // Sort Dstores by number of files (ascending)
    List<Integer> sortedDstores = new ArrayList<>(dstorePorts);
    sortedDstores.sort(Comparator.comparingInt(d -> filesPerDstore.getOrDefault(d, 0)));

    // Select the R Dstores with fewest files
    return sortedDstores.subList(0, Math.min(replicationFactor, sortedDstores.size()));
  }

  private int getDstorePort(Socket socket) {
    for (Map.Entry<Integer, Socket> entry : dstoreConnections.entrySet()) {
      if (entry.getValue().equals(socket)) {
        return entry.getKey();
      }
    }
    return 0; // Not found
  }

  public static void main(String[] args) {
    if (args.length != 4) {
      System.err.println("Usage: java Controller <port> <replication factor> <timeout> <rebalance period>");
      return;
    }

    try {
      int port = Integer.parseInt(args[0]);
      int replicationFactor = Integer.parseInt(args[1]);
      int timeout = Integer.parseInt(args[2]);
      int rebalancePeriod = Integer.parseInt(args[3]);

      Controller controller = new Controller(port, replicationFactor, timeout, rebalancePeriod);
      controller.start();
    } catch (NumberFormatException e) {
      System.err.println("Invalid arguments: " + e.getMessage());
    }
  }

  private enum FileState {
    NONE,
    STORE_IN_PROGRESS,
    STORE_COMPLETE,
    REMOVE_IN_PROGRESS
  }

  private static class StoreOperation {
    private final Socket clientSocket;
    private final String filename;
    private final long filesize;
    private final List<Integer> selectedDstores;
    private final Set<Integer> acknowledgedDstores = Collections.synchronizedSet(new HashSet<>());

    public StoreOperation(Socket clientSocket, String filename, long filesize, List<Integer> selectedDstores) {
      this.clientSocket = clientSocket;
      this.filename = filename;
      this.filesize = filesize;
      this.selectedDstores = selectedDstores;
    }

    public void addAck(int dstorePort) {
      acknowledgedDstores.add(dstorePort);
    }

    public boolean isComplete() {
      return acknowledgedDstores.size() >= selectedDstores.size();
    }

    public Socket getClientSocket() {
      return clientSocket;
    }

    public String getFilename() {
      return filename;
    }

    public long getFilesize() {
      return filesize;
    }

    public List<Integer> getSelectedDstores() {
      return selectedDstores;
    }
  }

  private static class RemoveOperation {
    private final Socket clientSocket;
    private final String filename;
    private final List<Integer> targetDstores;
    private final Set<Integer> acknowledgedDstores = Collections.synchronizedSet(new HashSet<>());

    public RemoveOperation(Socket clientSocket, String filename, List<Integer> targetDstores) {
      this.clientSocket = clientSocket;
      this.filename = filename;
      this.targetDstores = targetDstores;
    }

    public void addAck(int dstorePort) {
      acknowledgedDstores.add(dstorePort);
    }

    public boolean isComplete() {
      return acknowledgedDstores.size() >= targetDstores.size();
    }

    public Socket getClientSocket() {
      return clientSocket;
    }

    public String getFilename() {
      return filename;
    }
  }

  private static class ReloadState {
    private final String filename;
    private final List<Integer> remainingDstores;

    public ReloadState(String filename, List<Integer> remainingDstores) {
      this.filename = filename;
      this.remainingDstores = remainingDstores;
    }

    public String getFilename() {
      return filename;
    }

    public List<Integer> getRemainingDstores() {
      return remainingDstores;
    }
  }

  private static class RebalanceCommand {
    private final List<FileToSend> filesToSend = new ArrayList<>();
    private final List<String> filesToRemove = new ArrayList<>();

    public void addFileToSend(String filename, List<Integer> dstorePorts) {
      filesToSend.add(new FileToSend(filename, dstorePorts));
    }

    public void addFileToRemove(String filename) {
      filesToRemove.add(filename);
    }

    @Override
    public String toString() {
      StringBuilder builder = new StringBuilder();

      // Add files to send
      builder.append(filesToSend.size());
      for (FileToSend file : filesToSend) {
        builder.append(" ").append(file.getFilename());
        builder.append(" ").append(file.getDstorePorts().size());
        for (int port : file.getDstorePorts()) {
          builder.append(" ").append(port);
        }
      }

      // Add files to remove
      builder.append(" ").append(filesToRemove.size());
      for (String file : filesToRemove) {
        builder.append(" ").append(file);
      }

      return builder.toString();
    }
  }

  private static class FileToSend {
    private final String filename;
    private final List<Integer> dstorePorts;

    public FileToSend(String filename, List<Integer> dstorePorts) {
      this.filename = filename;
      this.dstorePorts = dstorePorts;
    }

    public String getFilename() {
      return filename;
    }

    public List<Integer> getDstorePorts() {
      return dstorePorts;
    }
  }
}