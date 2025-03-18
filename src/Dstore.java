import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

public class Dstore {
  private final int port;
  private final int cport;
  private final int timeout;
  private final String fileFolder;
  private Socket controllerSocket;
  private PrintWriter controllerWriter;
  private BufferedReader controllerReader;
  private boolean isRunning = true;
  private final Object rebalanceLock = new Object();
  private boolean rebalanceInProgress = false;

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
  }

  public void start() {
    // Prepare file folder
    try {
      Path folder = Paths.get(fileFolder);
      if (!Files.exists(folder)) {
        Files.createDirectories(folder);
      }

      // Clean existing files in the folder
      Files.walk(folder)
          .filter(Files::isRegularFile)
          .map(Path::toFile)
          .forEach(File::delete);
    } catch (IOException e) {
      System.err.println("Error preparing file folder: " + e.getMessage());
      return;
    }

    try {
      // Connect to Controller
      controllerSocket = new Socket("localhost", cport);
      controllerWriter = new PrintWriter(controllerSocket.getOutputStream(), true);
      controllerReader = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

      // Send JOIN message with port
      controllerWriter.println(Protocol.JOIN_TOKEN + " " + port);
      System.out.println("Sent JOIN " + port + " to Controller");

      // Start listening for controller messages
      startControllerMessageListener();

      // Start file transfer server
      startFileTransferServer();
    } catch (IOException e) {
      System.err.println("Error connecting to Controller: " + e.getMessage());
      return;
    }
  }

  private void startControllerMessageListener() {
    new Thread(() -> {
      try {
        String message;
        while (isRunning && (message = controllerReader.readLine()) != null) {
          System.out.println("Received from Controller: " + message);
          handleControllerMessage(message);
        }
      } catch (IOException e) {
        System.err.println("Lost connection to Controller");
        isRunning = false;
      }
    }).start();
  }

  private void startFileTransferServer() {
    new Thread(() -> {
      try (ServerSocket serverSocket = new ServerSocket(port)) {
        System.out.println("Dstore file transfer server started on port " + port);

        while (isRunning) {
          System.out.println("Waiting for client connections on port " + port + "...");
          Socket clientSocket = serverSocket.accept();
          System.out.println("New file transfer connection accepted from " + clientSocket.getInetAddress());

          // Handle connection in new thread
          new Thread(() -> handleFileTransferConnection(clientSocket)).start();
        }
      } catch (IOException e) {
        System.err.println("Error starting file transfer server: " + e.getMessage());
        isRunning = false;
      }
    }).start();
  }

  private void handleControllerMessage(String message) {
    String[] parts = message.split(" ");
    String command = parts[0];

    switch (command) {
      case Protocol.LIST_TOKEN:
        handleListRequest();
        break;
      case Protocol.REMOVE_TOKEN:
        if (parts.length >= 2) {
          handleRemoveRequest(parts[1]);
        }
        break;
      case Protocol.REBALANCE_TOKEN:
        synchronized (rebalanceLock) {
          rebalanceInProgress = true;
        }
        handleRebalanceRequest(message.substring(command.length() + 1));
        break;
      default:
        System.out.println("Unknown command from controller: " + command);
    }
  }

  private void handleListRequest() {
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

    controllerWriter.println(response.toString());
  }

  private void handleRemoveRequest(String filename) {
    File file = new File(fileFolder + File.separator + filename);

    if (file.exists()) {
      if (file.delete()) {
        controllerWriter.println(Protocol.REMOVE_ACK_TOKEN + " " + filename);
      } else {
        System.err.println("Failed to delete file: " + filename);
        controllerWriter.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + filename);
      }
    } else {
      controllerWriter.println(Protocol.ERROR_FILE_DOES_NOT_EXIST_TOKEN + " " + filename);
    }
  }

  private void handleRebalanceRequest(String params) {
    try {
      String[] parts = params.split(" ");
      int index = 0;

      // Process files to send
      int numFilesToSend = Integer.parseInt(parts[index++]);

      List<RebalanceTask> sendTasks = new ArrayList<>();

      for (int i = 0; i < numFilesToSend; i++) {
        String filename = parts[index++];
        int numDstores = Integer.parseInt(parts[index++]);

        List<Integer> targetPorts = new ArrayList<>();
        for (int j = 0; j < numDstores; j++) {
          targetPorts.add(Integer.parseInt(parts[index++]));
        }

        sendTasks.add(new RebalanceTask(filename, targetPorts));
      }

      // Process files to remove
      int numFilesToRemove = Integer.parseInt(parts[index++]);
      List<String> filesToRemove = new ArrayList<>();

      for (int i = 0; i < numFilesToRemove; i++) {
        filesToRemove.add(parts[index++]);
      }

      // Execute rebalance tasks
      executeSendTasks(sendTasks);
      executeRemoveTasks(filesToRemove);

      // Signal completion
      controllerWriter.println(Protocol.REBALANCE_COMPLETE_TOKEN);

      synchronized (rebalanceLock) {
        rebalanceInProgress = false;
        rebalanceLock.notifyAll();
      }

    } catch (Exception e) {
      System.err.println("Error during rebalance: " + e.getMessage());
      controllerWriter.println(Protocol.REBALANCE_COMPLETE_TOKEN);

      synchronized (rebalanceLock) {
        rebalanceInProgress = false;
        rebalanceLock.notifyAll();
      }
    }
  }

  private void executeSendTasks(List<RebalanceTask> tasks) {
    for (RebalanceTask task : tasks) {
      File file = new File(fileFolder + File.separator + task.filename);

      if (!file.exists()) {
        System.err.println("File not found for rebalance: " + task.filename);
        continue;
      }

      long fileSize = file.length();

      for (int targetPort : task.targetPorts) {
        try (Socket socket = new Socket("localhost", targetPort);
            PrintWriter writer = new PrintWriter(socket.getOutputStream(), true);
            OutputStream dataOut = socket.getOutputStream();
            BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            FileInputStream fileIn = new FileInputStream(file)) {

          // Send rebalance store message
          writer.println(Protocol.REBALANCE_STORE_TOKEN + " " + task.filename + " " + fileSize);

          // Wait for ACK
          String response = reader.readLine();
          if (Protocol.ACK_TOKEN.equals(response)) {
            // Send file data
            byte[] buffer = new byte[8192];
            int bytesRead;

            while ((bytesRead = fileIn.read(buffer)) != -1) {
              dataOut.write(buffer, 0, bytesRead);
            }
            dataOut.flush();
          } else {
            System.err.println("Unexpected response during rebalance: " + response);
          }

        } catch (IOException e) {
          System.err.println("Error sending file to Dstore " + targetPort + ": " + e.getMessage());
        }
      }
    }
  }

  private void executeRemoveTasks(List<String> filenames) {
    for (String filename : filenames) {
      File file = new File(fileFolder + File.separator + filename);
      if (file.exists()) {
        if (!file.delete()) {
          System.err.println("Failed to delete file during rebalance: " + filename);
        }
      }
    }
  }

  private void handleFileTransferConnection(Socket socket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
      PrintWriter writer = new PrintWriter(socket.getOutputStream(), true); // Enable autoflush

      String message = reader.readLine();
      System.out.println("Received message from client: " + message);

      if (message == null) {
        System.out.println("Null message received, closing connection");
        socket.close();
        return;
      }

      System.out.println("File transfer request: " + message);

      String[] parts = message.split(" ");
      String command = parts[0];

      synchronized (rebalanceLock) {
        while (rebalanceInProgress) {
          try {
            System.out.println("Rebalance in progress, waiting...");
            rebalanceLock.wait();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      }

      switch (command) {
        case Protocol.STORE_TOKEN:
          if (parts.length >= 3) {
            System.out.println("Processing STORE request for " + parts[1] + " (" + parts[2] + " bytes)");
            handleStoreRequest(socket, writer, reader, parts[1], Integer.parseInt(parts[2]));
          } else {
            System.out.println("Invalid STORE request: " + message);
          }
          break;

        case Protocol.LOAD_DATA_TOKEN:
          if (parts.length >= 2) {
            System.out.println("Processing LOAD_DATA request for " + parts[1]);
            handleLoadRequest(socket, parts[1]);
          } else {
            System.out.println("Invalid LOAD_DATA request: " + message);
          }
          break;

        case Protocol.REBALANCE_STORE_TOKEN:
          if (parts.length >= 3) {
            System.out.println("Processing REBALANCE_STORE request for " + parts[1]);
            handleRebalanceStoreRequest(socket, writer, parts[1], Long.parseLong(parts[2]));
          } else {
            System.out.println("Invalid REBALANCE_STORE request: " + message);
          }
          break;

        default:
          System.err.println("Unknown file transfer command: " + command);
      }
    } catch (IOException e) {
      System.err.println("Error handling file transfer: " + e.getMessage());
      e.printStackTrace();
    } finally {
      try {
        socket.close();
      } catch (IOException e) {
        System.err.println("Error closing socket: " + e.getMessage());
      }
    }
  }

  private void handleStoreRequest(Socket socket, PrintWriter writer, BufferedReader reader,
      String filename, int filesize) throws IOException {
    System.out.println("Handling STORE request for " + filename + " (" + filesize + " bytes)");
    File file = new File(fileFolder + File.separator + filename);

    // Set socket timeout to handle issues with file transfer
    socket.setSoTimeout(timeout);

    // Send ACK to indicate ready to receive data
    writer.println(Protocol.ACK_TOKEN);
    writer.flush();
    System.out.println("Sent ACK to client for " + filename);

    try (FileOutputStream fileOut = new FileOutputStream(file)) {
      InputStream in = socket.getInputStream();
      byte[] buffer = new byte[8192];
      int bytesRead;
      int totalBytesRead = 0;

      // Read file data
      while (totalBytesRead < filesize &&
          (bytesRead = in.read(buffer, 0, Math.min(buffer.length, filesize - totalBytesRead))) != -1) {
        fileOut.write(buffer, 0, bytesRead);
        totalBytesRead += bytesRead;
        System.out.println("Read " + totalBytesRead + "/" + filesize + " bytes for " + filename);
      }

      System.out.println("File " + filename + " stored successfully (" + totalBytesRead + "/" + filesize + " bytes)");
    } catch (IOException e) {
      System.err.println("Error receiving file data for " + filename + ": " + e.getMessage());
      e.printStackTrace();
      file.delete(); // Clean up partially written file
      throw e; // Re-throw to indicate failure
    }

    // Notify controller of successful store
    controllerWriter.println(Protocol.STORE_ACK_TOKEN + " " + filename);
    controllerWriter.flush();
    System.out.println("Sent STORE_ACK to Controller for " + filename);
  }

  private void handleLoadRequest(Socket socket, String filename) throws IOException {
    File file = new File(fileFolder + File.separator + filename);

    if (!file.exists()) {
      // Close connection if file doesn't exist (as per protocol)
      socket.close();
      return;
    }

    try (FileInputStream fileIn = new FileInputStream(file);
        OutputStream out = socket.getOutputStream()) {

      // Send file data
      byte[] buffer = new byte[8192];
      int bytesRead;

      while ((bytesRead = fileIn.read(buffer)) != -1) {
        out.write(buffer, 0, bytesRead);
      }
    }
  }

  private void handleRebalanceStoreRequest(Socket socket, PrintWriter writer,
      String filename, long filesize) throws IOException {
    File file = new File(fileFolder + File.separator + filename);

    // Send ACK to indicate ready to receive data
    writer.println(Protocol.ACK_TOKEN);

    try (FileOutputStream fileOut = new FileOutputStream(file)) {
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
    }
  }

  private static class RebalanceTask {
    private final String filename;
    private final List<Integer> targetPorts;

    public RebalanceTask(String filename, List<Integer> targetPorts) {
      this.filename = filename;
      this.targetPorts = targetPorts;
    }
  }
}