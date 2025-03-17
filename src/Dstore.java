import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

public class Dstore {
  private int port;
  private int cport;
  private int timeout;
  private String fileFolder;
  private ServerSocket serverSocket;
  private Socket controllerSocket;
  private PrintWriter controllerWriter;
  private BufferedReader controllerReader;

  // Store client connections
  private Map<Socket, PrintWriter> clientWriters = new ConcurrentHashMap<>();
  private Map<Socket, BufferedReader> clientReaders = new ConcurrentHashMap<>();

  public Dstore(int port, int cport, int timeout, String fileFolder) {
    this.port = port;
    this.cport = cport;
    this.timeout = timeout;
    this.fileFolder = fileFolder;
  }

  public void start() {
    // Clear the file folder
    clearFileFolder();

    try {
      // Create server socket to listen for client connections
      serverSocket = new ServerSocket(port);
      System.out.println("Dstore started on port " + port);

      // Connect to the controller
      connectToController();

      // Start a thread to listen for controller messages
      new Thread(() -> listenForControllerMessages()).start();

      // Listen for client connections
      while (true) {
        try {
          Socket clientSocket = serverSocket.accept();
          clientSocket.setSoTimeout(timeout);

          // Handle each client connection in a new thread
          new Thread(() -> handleClientConnection(clientSocket)).start();
        } catch (IOException e) {
          System.err.println("Error accepting client connection: " + e.getMessage());
        }
      }
    } catch (IOException e) {
      System.err.println("Error starting Dstore: " + e.getMessage());
    }
  }

  private void clearFileFolder() {
    try {
      File folder = new File(fileFolder);
      if (folder.exists() && folder.isDirectory()) {
        for (File file : folder.listFiles()) {
          if (file.isFile()) {
            file.delete();
          }
        }
      }
    } catch (Exception e) {
      System.err.println("Error clearing file folder: " + e.getMessage());
    }
  }

  private void connectToController() {
    try {
      controllerSocket = new Socket("localhost", cport);
      controllerSocket.setSoTimeout(timeout);

      controllerWriter = new PrintWriter(controllerSocket.getOutputStream(), true);
      controllerReader = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

      // Send JOIN message to controller
      controllerWriter.println("JOIN " + port);
      System.out.println("Connected to controller and sent JOIN message");
    } catch (IOException e) {
      System.err.println("Error connecting to controller: " + e.getMessage());
      System.exit(1);
    }
  }

  private void listenForControllerMessages() {
    try {
      String message;
      while ((message = controllerReader.readLine()) != null) {
        handleControllerMessage(message);
      }
    } catch (IOException e) {
      System.err.println("Error reading from controller: " + e.getMessage());
      System.exit(1);
    }
  }

  private void handleControllerMessage(String message) {
    System.out.println("Message from controller: " + message);
    String[] parts = message.split(" ");
    String command = parts[0];

    if (command.equals("REMOVE")) {
      handleRemove(parts);
    } else if (command.equals("LIST")) {
      handleList();
    } else if (command.equals("REBALANCE")) {
      handleRebalance(parts);
    } else {
      System.err.println("Unknown command from controller: " + command);
    }
  }

  private void handleClientConnection(Socket clientSocket) {
    try {
      BufferedReader reader = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
      PrintWriter writer = new PrintWriter(clientSocket.getOutputStream(), true);

      clientReaders.put(clientSocket, reader);
      clientWriters.put(clientSocket, writer);

      String message = reader.readLine();
      if (message == null) {
        closeClientConnection(clientSocket);
        return;
      }

      String[] parts = message.split(" ");
      String command = parts[0];

      if (command.equals("STORE")) {
        handleStore(clientSocket, reader, writer, parts);
      } else if (command.equals("LOAD_DATA")) {
        handleLoadData(clientSocket, writer, parts);
      } else if (command.equals("REBALANCE_STORE")) {
        handleRebalanceStore(clientSocket, reader, writer, parts);
      } else {
        System.err.println("Unknown command from client: " + command);
        closeClientConnection(clientSocket);
      }
    } catch (IOException e) {
      System.err.println("Error handling client connection: " + e.getMessage());
      closeClientConnection(clientSocket);
    }
  }

  private void closeClientConnection(Socket clientSocket) {
    try {
      clientReaders.remove(clientSocket);
      clientWriters.remove(clientSocket);
      clientSocket.close();
    } catch (IOException e) {
      System.err.println("Error closing client connection: " + e.getMessage());
    }
  }

  private void handleStore(Socket clientSocket, BufferedReader reader, PrintWriter writer, String[] parts) {
    if (parts.length != 3) {
      System.err.println("Malformed STORE message");
      closeClientConnection(clientSocket);
      return;
    }

    try {
      String filename = parts[1];
      long filesize = Long.parseLong(parts[2]);

      // Acknowledge that we're ready to receive the file
      writer.println("ACK");

      // Read the file content
      byte[] content = new byte[(int) filesize];
      InputStream inputStream = clientSocket.getInputStream();

      int bytesRead = 0;
      while (bytesRead < filesize) {
        int read = inputStream.read(content, bytesRead, (int) (filesize - bytesRead));
        if (read == -1) {
          break;
        }
        bytesRead += read;
      }

      // Save the file
      String filePath = fileFolder + File.separator + filename;
      Files.write(Paths.get(filePath), content);

      // Send acknowledgment to controller
      controllerWriter.println("STORE_ACK " + filename);
      System.out.println("File " + filename + " stored successfully");

      // Close the client connection
      closeClientConnection(clientSocket);
    } catch (NumberFormatException e) {
      System.err.println("Invalid file size: " + e.getMessage());
      closeClientConnection(clientSocket);
    } catch (IOException e) {
      System.err.println("Error storing file: " + e.getMessage());
      closeClientConnection(clientSocket);
    }
  }

  private void handleLoadData(Socket clientSocket, PrintWriter writer, String[] parts) {
    if (parts.length != 2) {
      System.err.println("Malformed LOAD_DATA message");
      closeClientConnection(clientSocket);
      return;
    }

    try {
      String filename = parts[1];
      String filePath = fileFolder + File.separator + filename;
      File file = new File(filePath);

      if (!file.exists() || !file.isFile()) {
        System.err.println("File " + filename + " not found");
        closeClientConnection(clientSocket);
        return;
      }

      // Read the file
      byte[] content = Files.readAllBytes(Paths.get(filePath));

      // Send the file content
      OutputStream outputStream = clientSocket.getOutputStream();
      outputStream.write(content);
      outputStream.flush();

      System.out.println("File " + filename + " sent to client");

      // Close the client connection
      closeClientConnection(clientSocket);
    } catch (IOException e) {
      System.err.println("Error loading file: " + e.getMessage());
      closeClientConnection(clientSocket);
    }
  }

  private void handleRemove(String[] parts) {
    if (parts.length != 2) {
      System.err.println("Malformed REMOVE message");
      return;
    }

    String filename = parts[1];
    String filePath = fileFolder + File.separator + filename;
    File file = new File(filePath);

    if (!file.exists() || !file.isFile()) {
      // File doesn't exist
      controllerWriter.println("ERROR_FILE_DOES_NOT_EXIST " + filename);
      return;
    }

    try {
      // Delete the file
      Files.delete(Paths.get(filePath));

      // Send acknowledgment to controller
      controllerWriter.println("REMOVE_ACK " + filename);
      System.out.println("File " + filename + " removed successfully");
    } catch (IOException e) {
      System.err.println("Error removing file: " + e.getMessage());
    }
  }

  private void handleList() {
    try {
      File folder = new File(fileFolder);
      StringBuilder fileList = new StringBuilder("LIST");

      if (folder.exists() && folder.isDirectory()) {
        for (File file : folder.listFiles()) {
          if (file.isFile()) {
            fileList.append(" ").append(file.getName());
          }
        }
      }

      // Send the list to controller
      controllerWriter.println(fileList.toString());
    } catch (Exception e) {
      System.err.println("Error listing files: " + e.getMessage());
    }
  }

  private void handleRebalance(String[] parts) {
    // TODO: Implement rebalance
    System.out.println("Rebalance operation received - not yet implemented");

    // Send completion message to controller
    controllerWriter.println("REBALANCE_COMPLETE");
  }

  private void handleRebalanceStore(Socket clientSocket, BufferedReader reader, PrintWriter writer, String[] parts) {
    // TODO: Implement rebalance store
    System.out.println("Rebalance store operation received - not yet implemented");
    closeClientConnection(clientSocket);
  }

  public static void main(String[] args) {
    if (args.length != 4) {
      System.out.println("Usage: java Dstore port cport timeout file_folder");
      return;
    }

    try {
      int port = Integer.parseInt(args[0]);
      int cport = Integer.parseInt(args[1]);
      int timeout = Integer.parseInt(args[2]);
      String fileFolder = args[3];

      Dstore dstore = new Dstore(port, cport, timeout, fileFolder);
      dstore.start();
    } catch (NumberFormatException e) {
      System.err.println("Invalid argument: " + e.getMessage());
    }
  }
}