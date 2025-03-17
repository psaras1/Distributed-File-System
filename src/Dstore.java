import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.concurrent.*;

public class Dstore {
  // Dstore parameters
  private int port;           // Port this Dstore listens on
  private int cport;          // Controller's port
  private int timeout;        // Operation timeout
  private String fileFolder;  // Folder to store files

  // Socket to communicate with Controller
  private Socket controllerSocket;
  private PrintWriter controllerWriter;
  private BufferedReader controllerReader;

  // Main method to start the Dstore
  public static void main(String[] args) {
    // Validate and parse command line arguments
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

  // Constructor
  public Dstore(int port, int cport, int timeout, String fileFolder) {
    this.port = port;
    this.cport = cport;
    this.timeout = timeout;
    this.fileFolder = fileFolder;
  }

  // Start the Dstore
  public void start() {
    // Ensure file folder exists and is empty
    try {
      Path folderPath = Paths.get(fileFolder);
      if (!Files.exists(folderPath)) {
        Files.createDirectories(folderPath);
      }

      // Delete existing files in the folder
      Files.walk(folderPath)
          .filter(Files::isRegularFile)
          .map(Path::toFile)
          .forEach(File::delete);
    } catch (IOException e) {
      System.err.println("Error preparing file folder: " + e.getMessage());
      System.exit(1);
    }

    // Connect to Controller
    try {
      controllerSocket = new Socket("localhost", cport);
      controllerWriter = new PrintWriter(controllerSocket.getOutputStream(), true);
      controllerReader = new BufferedReader(new InputStreamReader(controllerSocket.getInputStream()));

      // Send JOIN message to Controller
      controllerWriter.println(Protocol.JOIN_TOKEN + " " + port);

      // Start a thread to listen for Controller messages
      startControllerMessageListener();

      // Start server socket to accept file transfer connections
      startFileTransferServer();

    } catch (IOException e) {
      System.err.println("Error connecting to Controller: " + e.getMessage());
      System.exit(1);
    }
  }

  // Listen for messages from Controller
  private void startControllerMessageListener() {
    new Thread(() -> {
      try {
        String message;
        while ((message = controllerReader.readLine()) != null) {
          // TODO: Handle different types of messages from Controller
          handleControllerMessage(message);
        }
      } catch (IOException e) {
        System.err.println("Lost connection to Controller");
        System.exit(1);
      }
    }).start();
  }

  // Handle messages from Controller
  private void handleControllerMessage(String message) {
    // TODO: Implement message handling for different protocol messages
    System.out.println("Received from Controller: " + message);
  }

  // Start server to accept file transfer connections
  private void startFileTransferServer() {
    new Thread(() -> {
      try {
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("Dstore file transfer server started on port " + port);

        while (true) {
          Socket clientSocket = serverSocket.accept();
          // TODO: Handle file transfer connections
          handleFileTransferConnection(clientSocket);
        }
      } catch (IOException e) {
        System.err.println("Error starting file transfer server: " + e.getMessage());
      }
    }).start();
  }

  // Handle individual file transfer connections
  private void handleFileTransferConnection(Socket socket) {
    // TODO: Implement file transfer logic
    System.out.println("New file transfer connection");
  }
}