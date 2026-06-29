import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class Dstore {
  private final int port;
  private final int cport;
  private final int timeout;
  private final String fileFolder;
  private Socket controllerSocket;
  private PrintWriter controllerWriter;
  private BufferedReader controllerReader;
  private final AtomicBoolean isRunning = new AtomicBoolean(true);
  private final Object rebalanceLock = new Object();
  private volatile boolean rebalanceInProgress = false;
  private final ScheduledExecutorService heartbeatService = Executors.newSingleThreadScheduledExecutor();

  public static void main(String[] args) {
    if (args.length != 4) {
      System.out.println("Usage: java Dstore port cport timeout file_folder");
      System.exit(1);
    }

    try {
      int port = Integer.parseInt(args[0]);
      int cport = Integer.parseInt(args[1]);
      int timeout = Integer.parseInt(args[2]);
      String fileFolder = args[3];

      Dstore dstore = new Dstore(port, cport, timeout, fileFolder);
      dstore.start();
    } catch (NumberFormatException e) {
      System.out.println("Invalid argument format.");
      System.exit(1);
    }
  }

  public Dstore(int port, int cport, int timeout, String fileFolder) {
    this.port = port;
    this.cport = cport;
    this.timeout = timeout;
    this.fileFolder = fileFolder;

    System.out.println("Dstore initialized with:");
    System.out.println("- Port: " + port);
    System.out.println("- Controller port: " + cport);
    System.out.println("- Timeout: " + timeout + "ms");
    System.out.println("- File folder: " + fileFolder);
  }

  public void start() {
    // Prepare file folder
    try {
      Path folder = Paths.get(fileFolder);
      if (!Files.exists(folder)) {
        Files.createDirectories(folder);
        System.out.println("Created file folder: " + fileFolder);
      }

      // Clean existing files in the folder
      Files.walk(folder)
          .filter(Files::isRegularFile)
          .map(Path::toFile)
          .forEach(File::delete);

      System.out.println("Cleaned existing files in folder: " + fileFolder);
    } catch (IOException e) {
      System.err.println("Error preparing file folder: " + e.getMessage());
      e.printStackTrace();
      return;
    }

    // Connect to Controller
    connectToController();

    // Start file transfer server
    startFileTransferServer();
  }

  private void connectToController() {
    try {
      System.out.println("Connecting to Controller at localhost:" + cport);
      controllerSocket = new Socket("localhost", cport);

      // IMPORTANT: No timeout for the controller connection!
      // This was causing the connections to drop after periods of inactivity

      controllerWriter = new PrintWriter(controllerSocket.getOutputStream(), true);
      controllerReader = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

      // Send JOIN message with port
      controllerWriter.println(Protocol.JOIN_TOKEN + " " + port);
      System.out.println("Sent JOIN " + port + " to Controller");

      // Start the heartbeat to keep connection alive
      startHeartbeat();

      // Start listening for controller messages
      Thread controllerListenerThread = new Thread(this::listenForControllerMessages);
      controllerListenerThread.setDaemon(true);
      controllerListenerThread.start();
    } catch (IOException e) {
      System.err.println("Error connecting to Controller: " + e.getMessage());
      e.printStackTrace();
      cleanup();
    }
  }

  private void startHeartbeat() {
    // Send periodic LIST commands to avoid connection timeouts
    heartbeatService.scheduleAtFixedRate(() -> {
      try {
        if (controllerSocket != null && !controllerSocket.isClosed() && controllerWriter != null) {
          // Send an empty list request as a heartbeat
          handleListRequest();
        }
      } catch (Exception e) {
        System.err.println("Error in heartbeat: " + e.getMessage());
      }
    }, timeout / 2, timeout / 2, TimeUnit.MILLISECONDS);
  }

  private void startFileTransferServer() {
    try (ServerSocket serverSocket = new ServerSocket(port)) {
      serverSocket.setSoTimeout(0); // No timeout for accept
      System.out.println("Dstore file transfer server started on port " + port);

      while (isRunning.get()) {
        try {
          Socket clientSocket = serverSocket.accept();
          clientSocket.setSoTimeout(timeout); // Set timeout for client operations
          System.out.println("New file transfer connection from " + clientSocket.getInetAddress());

          // Handle each connection in a new thread
          Thread handlerThread = new Thread(() -> handleFileTransferConnection(clientSocket));
          handlerThread.setDaemon(true);
          handlerThread.start();
        } catch (IOException e) {
          if (isRunning.get()) {
            System.err.println("Error accepting connection: " + e.getMessage());
            e.printStackTrace();
          }
        }
      }
    } catch (IOException e) {
      if (isRunning.get()) {
        System.err.println("Error starting file transfer server: " + e.getMessage());
        e.printStackTrace();
        isRunning.set(false);
      }
    }

    // If we exit the server loop, make sure we clean up
    cleanup();
  }

  private void cleanup() {
    isRunning.set(false);

    // Shutdown heartbeat service
    try {
      heartbeatService.shutdown();
      if (!heartbeatService.awaitTermination(5, TimeUnit.SECONDS)) {
        heartbeatService.shutdownNow();
      }
    } catch (InterruptedException e) {
      heartbeatService.shutdownNow();
      Thread.currentThread().interrupt();
    }

    try {
      if (controllerSocket != null && !controllerSocket.isClosed()) {
        controllerSocket.close();
        System.out.println("Closed connection to Controller");
      }
    } catch (IOException e) {
      System.err.println("Error closing controller socket: " + e.getMessage());
    }
    System.out.println("Dstore shutdown complete");
  }

  private void listenForControllerMessages() {
    try {
      String message;
      while (isRunning.get() && (message = controllerReader.readLine()) != null) {
        System.out.println("Received from Controller: " + message);
        handleControllerMessage(message);
      }
    } catch (IOException e) {
      if (isRunning.get()) {
        System.err.println("Lost connection to Controller: " + e.getMessage());
        e.printStackTrace();
        // Try to reconnect
        reconnectToController();
      }
    }
  }

  private void reconnectToController() {
    System.out.println("Attempting to reconnect to controller...");
    int maxAttempts = 5;
    int attempt = 0;
    boolean connected = false;

    while (isRunning.get() && !connected && attempt < maxAttempts) {
      attempt++;
      try {
        // Wait a bit before retrying
        Thread.sleep(1000 * attempt);

        // Close old socket if it exists
        if (controllerSocket != null && !controllerSocket.isClosed()) {
          try {
            controllerSocket.close();
          } catch (IOException e) {
            // Ignore
          }
        }

        // Try to connect again
        connectToController();
        connected = true;
      } catch (Exception e) {
        System.err.println("Reconnect attempt " + attempt + " failed: " + e.getMessage());
      }
    }

    if (!connected) {
      System.err.println("Failed to reconnect to controller after " + maxAttempts + " attempts. Shutting down.");
      isRunning.set(false);
    }
  }

  private void handleControllerMessage(String message) {
    String[] parts = message.split(" ");
    if (parts.length == 0) return;

    String command = parts[0];

    try {
      switch (command) {
        case Protocol.LIST_TOKEN:
          handleListRequest();
          break;
        case Protocol.REMOVE_TOKEN:
          if (parts.length >= 2) {
            handleRemoveRequest(parts[1]);
          } else {
            System.err.println("Invalid REMOVE message format");
          }
          break;
        case Protocol.REBALANCE_TOKEN:
          synchronized (rebalanceLock) {
            rebalanceInProgress = true;
          }
          try {
            handleRebalanceRequest(message.substring(command.length() + 1));
          } finally {
            synchronized (rebalanceLock) {
              rebalanceInProgress = false;
              rebalanceLock.notifyAll();
            }
          }
          break;
        default:
          System.out.println("Unknown command from controller: " + command);
      }
    } catch (Exception e) {
      System.err.println("Error handling controller message '" + message + "': " + e.getMessage());
      e.printStackTrace();
    }
  }

  private void handleListRequest() {
    try {
      File folder = new File(fileFolder);
      File[] files = folder.listFiles();

      StringBuilder response = new StringBuilder(Protocol.LIST_TOKEN);

      if (files != null) {
        for (File file : files) {
          if (file.isFile()) {
            response.append(" ").append(file.getName());
          }
        }
      }

      String responseStr = response.toString();
      System.out.println("Sending LIST response: " + responseStr);
      controllerWriter.println(responseStr);
      controllerWriter.flush(); // Explicitly flush to ensure data is sent
    } catch (Exception e) {
      System.err.println("Error handling LIST request: " + e.getMessage());
      e.printStackTrace();
    }
  }

  private void handleRemoveRequest(String filename) {
    try {
      File file = new File(fileFolder + File.separator + filename);
      System.out.println("Handling REMOVE request for " + filename);

      if (file.exists()) {
        if (file.delete()) {
          System.out.println("Deleted file: " + filename);
          controllerWriter.println(Protocol.REMOVE_ACK_TOKEN + " " + filename);
        } else {
          System.err.println("Failed to delete file: " + filename);
          controllerWriter.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + filename);
        }
      } else {
        System.out.println("File not found for removal: " + filename);
        controllerWriter.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + filename);
      }
      controllerWriter.flush(); // Explicitly flush to ensure data is sent
    } catch (Exception e) {
      System.err.println("Error handling REMOVE request: " + e.getMessage());
      e.printStackTrace();
    }
  }

  private void handleRebalanceRequest(String params) {
    try {
      String[] parts = params.split(" ");

      if (parts.length < 1) {
        System.err.println("Invalid REBALANCE message format");
        controllerWriter.println(Protocol.REBALANCE_COMPLETE_TOKEN);
        controllerWriter.flush();
        return;
      }

      // For now, just handle the simplest case - acknowledge the request
      System.out.println("Handling REBALANCE request (simplified version)");
      controllerWriter.println(Protocol.REBALANCE_COMPLETE_TOKEN);
      controllerWriter.flush(); // Explicitly flush to ensure data is sent
    } catch (Exception e) {
      System.err.println("Error during rebalance: " + e.getMessage());
      e.printStackTrace();
      try {
        controllerWriter.println(Protocol.REBALANCE_COMPLETE_TOKEN);
        controllerWriter.flush();
      } catch (Exception ex) {
        System.err.println("Error sending REBALANCE_COMPLETE: " + ex.getMessage());
      }
    }
  }

  private void handleFileTransferConnection(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);

      String message = reader.readLine();
      if (message == null) {
        System.out.println("Null message received, closing connection");
        socket.close();
        return;
      }

      System.out.println("File transfer request: " + message);

      String[] parts = message.split(" ");
      if (parts.length == 0) {
        socket.close();
        return;
      }

      String command = parts[0];

      // Wait if rebalance is in progress
      synchronized (rebalanceLock) {
        if (rebalanceInProgress) {
          try {
            System.out.println("Rebalance in progress, waiting before processing " + command);
            rebalanceLock.wait(timeout);

            if (rebalanceInProgress) {
              System.out.println("Rebalance still in progress after timeout, aborting operation");
              socket.close();
              return;
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Wait interrupted: " + e.getMessage());
            socket.close();
            return;
          }
        }
      }

      switch (command) {
        case Protocol.STORE_TOKEN:
          if (parts.length >= 3) {
            System.out.println("Processing STORE request for " + parts[1] + " (" + parts[2] + " bytes)");
            handleStoreRequest(socket, writer, parts[1], Integer.parseInt(parts[2]));
          } else {
            System.out.println("Invalid STORE request: " + message);
            socket.close();
          }
          break;

        case Protocol.LOAD_DATA_TOKEN:
          if (parts.length >= 2) {
            System.out.println("Processing LOAD_DATA request for " + parts[1]);
            handleLoadRequest(socket, parts[1]);
          } else {
            System.out.println("Invalid LOAD_DATA request: " + message);
            socket.close();
          }
          break;

        case Protocol.REBALANCE_STORE_TOKEN:
          if (parts.length >= 3) {
            System.out.println("Processing REBALANCE_STORE request for " + parts[1]);
            handleRebalanceStoreRequest(socket, writer, parts[1], Long.parseLong(parts[2]));
          } else {
            System.out.println("Invalid REBALANCE_STORE request: " + message);
            socket.close();
          }
          break;

        default:
          System.err.println("Unknown file transfer command: " + command);
          socket.close();
      }
    } catch (IOException e) {
      System.err.println("Error handling file transfer: " + e.getMessage());
      e.printStackTrace();
    } finally {
      try {
        if (socket != null && !socket.isClosed()) {
          socket.close();
        }
      } catch (IOException e) {
        System.err.println("Error closing socket: " + e.getMessage());
      }
    }
  }

  private void handleStoreRequest(Socket socket, PrintWriter writer, String filename, int filesize)
      throws IOException {
    System.out.println("Handling STORE request for " + filename + " (" + filesize + " bytes)");

    // Ensure the file path is correct
    String filePath = fileFolder + File.separator + filename;
    File file = new File(filePath);

    // Make sure parent directory exists
    file.getParentFile().mkdirs();

    // Send ACK to indicate ready to receive data
    writer.println(Protocol.ACK_TOKEN);
    writer.flush(); // Explicitly flush to ensure data is sent
    System.out.println("Sent ACK to client for " + filename);

    FileOutputStream fileOut = null;
    try {
      fileOut = new FileOutputStream(file);
      InputStream in = socket.getInputStream();
      byte[] buffer = new byte[8192];
      int bytesRead;
      int totalBytesRead = 0;

      // Read file data
      while (totalBytesRead < filesize &&
          (bytesRead = in.read(buffer, 0, Math.min(buffer.length, filesize - totalBytesRead))) != -1) {
        fileOut.write(buffer, 0, bytesRead);
        totalBytesRead += bytesRead;

        if (totalBytesRead % 81920 == 0 || totalBytesRead == filesize) {
          System.out.println("Read " + totalBytesRead + "/" + filesize + " bytes for " + filename);
        }
      }

      // Verify we received the complete file
      if (totalBytesRead < filesize) {
        throw new IOException("Incomplete file received: " + totalBytesRead + "/" + filesize + " bytes");
      }

      System.out.println("File " + filename + " stored successfully (" + totalBytesRead + " bytes)");

      // Notify controller of successful store
      controllerWriter.println(Protocol.STORE_ACK_TOKEN + " " + filename);
      controllerWriter.flush(); // Explicitly flush to ensure data is sent
      System.out.println("Sent STORE_ACK to Controller for " + filename);
    } catch (IOException e) {
      System.err.println("Error receiving file data for " + filename + ": " + e.getMessage());
      e.printStackTrace();

      // Clean up the file if there was an error
      if (file.exists()) {
        file.delete();
      }
      throw e;
    } finally {
      if (fileOut != null) {
        try {
          fileOut.close();
        } catch (IOException e) {
          System.err.println("Error closing file output stream: " + e.getMessage());
        }
      }
    }
  }

  private void handleLoadRequest(Socket socket, String filename) throws IOException {
    File file = new File(fileFolder + File.separator + filename);
    System.out.println("Handling LOAD_DATA request for " + filename);

    if (!file.exists()) {
      // Close connection if file doesn't exist (as per protocol)
      System.out.println("File " + filename + " not found for LOAD_DATA request");
      socket.close();
      return;
    }

    FileInputStream fileIn = null;
    try {
      fileIn = new FileInputStream(file);
      OutputStream out = socket.getOutputStream();

      // Send file data
      byte[] buffer = new byte[8192];
      int bytesRead;
      long totalSent = 0;
      long fileSize = file.length();

      while ((bytesRead = fileIn.read(buffer)) != -1) {
        out.write(buffer, 0, bytesRead);
        totalSent += bytesRead;

        if (totalSent % 81920 == 0 || totalSent == fileSize) {
          System.out.println("Sent " + totalSent + "/" + fileSize + " bytes for " + filename);
        }
      }
      out.flush();

      System.out.println("File " + filename + " sent successfully (" + totalSent + " bytes)");
    } catch (IOException e) {
      System.err.println("Error sending file data for " + filename + ": " + e.getMessage());
      e.printStackTrace();
      throw e;
    } finally {
      if (fileIn != null) {
        try {
          fileIn.close();
        } catch (IOException e) {
          System.err.println("Error closing file input stream: " + e.getMessage());
        }
      }
    }
  }

  private void handleRebalanceStoreRequest(Socket socket, PrintWriter writer,
      String filename, long filesize) throws IOException {
    // For simplicity in this initial version, just store the file
    // We'll implement full rebalance in the next iteration
    File file = new File(fileFolder + File.separator + filename);
    System.out.println("Handling REBALANCE_STORE request for " + filename + " (" + filesize + " bytes)");

    // Send ACK to indicate ready to receive data
    writer.println(Protocol.ACK_TOKEN);
    writer.flush(); // Explicitly flush to ensure data is sent

    FileOutputStream fileOut = null;
    try {
      fileOut = new FileOutputStream(file);
      InputStream in = socket.getInputStream();
      byte[] buffer = new byte[8192];
      int bytesRead;
      long totalBytesRead = 0;

      // Read file data
      while (totalBytesRead < filesize &&
          (bytesRead = in.read(buffer, 0, (int)Math.min(buffer.length, filesize - totalBytesRead))) != -1) {
        fileOut.write(buffer, 0, bytesRead);
        totalBytesRead += bytesRead;

        // Break if we've read the whole file
        if (totalBytesRead >= filesize) {
          break;
        }
      }

      if (totalBytesRead < filesize) {
        throw new IOException("Incomplete file received during rebalance: " + totalBytesRead + "/" + filesize + " bytes");
      }

      System.out.println("File " + filename + " stored successfully during rebalance (" + totalBytesRead + " bytes)");
    } catch (IOException e) {
      System.err.println("Error receiving file data during rebalance for " + filename + ": " + e.getMessage());
      e.printStackTrace();

      // Clean up the file if there was an error
      if (file.exists()) {
        file.delete();
      }
      throw e;
    } finally {
      if (fileOut != null) {
        try {
          fileOut.close();
        } catch (IOException e) {
          System.err.println("Error closing file output stream: " + e.getMessage());
        }
      }
    }
  }
}