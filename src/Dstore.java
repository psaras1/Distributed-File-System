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
  // Handle messages from Controller
  private void handleControllerMessage(String message) {
    String[] tokens = message.split(" ");

    switch (tokens[0]) {
      case Protocol.LIST_TOKEN:
        // Respond with list of files in the folder
        File folder = new File(fileFolder);
        File[] files = folder.listFiles();

        StringBuilder response = new StringBuilder(Protocol.LIST_TOKEN);
        if (files != null) {
          for (File file : files) {
            response.append(" ").append(file.getName());
          }
        }

        controllerWriter.println(response.toString());
        break;
      case Protocol.STORE_TOKEN:
        // Handle store request
        if (tokens.length >= 3) {
          try {
            String filename = tokens[1];
            int filesize = Integer.parseInt(tokens[2]);
            handleStoreRequest(filename, filesize);
          } catch (NumberFormatException | IOException e) {
            System.err.println("Invalid STORE message: " + message);
          }
        }
        break;
      default:
        System.out.println("Unhandled message from Controller: " + message);
    }
  }

  // Handle store request from Controller
  private void handleStoreRequest(String filename, int filesize) throws IOException {
    // Prepare to receive file
    ServerSocket storeServerSocket = new ServerSocket(0); // Use any available port
    int storePort = storeServerSocket.getLocalPort();

    // Acknowledge the store request to Controller
    controllerWriter.println(Protocol.ACK_TOKEN);

    // Wait for client connection
    Socket clientSocket = storeServerSocket.accept();

    try (
        InputStream in = clientSocket.getInputStream();
        FileOutputStream fileOut = new FileOutputStream(new File(fileFolder, filename))
    ) {
      // Read file content
      byte[] buffer = new byte[1024];
      int bytesRead;
      int totalBytesRead = 0;

      while ((bytesRead = in.read(buffer)) != -1) {
        fileOut.write(buffer, 0, bytesRead);
        totalBytesRead += bytesRead;

        // Check if we've read the expected number of bytes
        if (totalBytesRead >= filesize) {
          break;
        }
      }

      // Verify file size
      if (totalBytesRead != filesize) {
        System.err.println("File size mismatch for " + filename);
        // Delete the incomplete file
        new File(fileFolder, filename).delete();
        return;
      }

      // Send STORE_ACK to Controller
      controllerWriter.println(Protocol.STORE_ACK_TOKEN + " " + filename);
    } finally {
      // Close client socket and store server socket
      clientSocket.close();
      storeServerSocket.close();
    }
  }

  // Start server to accept file transfer connections
  private void startFileTransferServer() {
    new Thread(() -> {
      try {
        ServerSocket serverSocket = new ServerSocket(port);
        System.out.println("Dstore file transfer server started on port " + port);

        while (true) {
          Socket clientSocket = serverSocket.accept();
          // Handle file transfer connection
          handleFileTransferConnection(clientSocket);
        }
      } catch (IOException e) {
        System.err.println("Error starting file transfer server: " + e.getMessage());
      }
    }).start();
  }


  // Handle individual file transfer connections
  private void handleFileTransferConnection(Socket socket) {
    try (BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        PrintWriter writer = new PrintWriter(socket.getOutputStream(), true)) {

      // Read first message
      String message = reader.readLine();

      if (message == null) {
        socket.close();
        return;
      }

      String[] tokens = message.split(" ");

      switch (tokens[0]) {
        case Protocol.STORE_TOKEN:
          if (tokens.length == 3) {
            String filename = tokens[1];
            int filesize = Integer.parseInt(tokens[2]);

            // Acknowledge store request
            writer.println(Protocol.ACK_TOKEN);

            // Receive file content
            try (FileOutputStream fileOut = new FileOutputStream(new File(fileFolder, filename))) {
              byte[] buffer = new byte[1024];
              int bytesRead;
              int totalBytesRead = 0;

              InputStream in = socket.getInputStream();
              while ((bytesRead = in.read(buffer)) != -1) {
                fileOut.write(buffer, 0, bytesRead);
                totalBytesRead += bytesRead;

                // Check if we've read the expected number of bytes
                if (totalBytesRead >= filesize) {
                  break;
                }
              }

              // Verify file size
              if (totalBytesRead != filesize) {
                System.err.println("File size mismatch for " + filename);
                // Delete the incomplete file
                new File(fileFolder, filename).delete();
                return;
              }

              // Send STORE_ACK to Controller
              controllerWriter.println(Protocol.STORE_ACK_TOKEN + " " + filename);
            }
          }
          break;
        default:
          System.err.println("Unhandled file transfer message: " + message);
      }
    } catch (IOException | NumberFormatException e) {
      System.err.println("Error handling file transfer: " + e.getMessage());
    } finally {
      try {
        socket.close();
      } catch (IOException e) {
        System.err.println("Error closing socket: " + e.getMessage());
      }
    }
  }
}