import java.util.*;
import java.util.concurrent.*;

public class FileIndex {
  // Represents possible states of a file in the system
  public enum FileState {
    STORE_IN_PROGRESS,
    STORE_COMPLETE,
    REMOVE_IN_PROGRESS
  }

  // Internal class to store file metadata
  private class FileInfo {
    String filename;
    int filesize;
    FileState state;
    Set<Integer> dstorePorts; // Dstores storing this file

    FileInfo(String filename, int filesize) {
      this.filename = filename;
      this.filesize = filesize;
      this.state = FileState.STORE_IN_PROGRESS;
      this.dstorePorts = ConcurrentHashMap.newKeySet();
    }
  }

  // Concurrent map to store file information
  private final ConcurrentMap<String, FileInfo> files;

  public FileIndex() {
    this.files = new ConcurrentHashMap<>();
  }

  /**
   * Add a new file to the index
   */
  public synchronized void addFile(String filename, int filesize) {
    files.put(filename, new FileInfo(filename, filesize));
  }

  /**
   * Add a Dstore port for a specific file
   */
  public synchronized boolean addDstoreForFile(String filename, int dstorePort) {
    FileInfo fileInfo = files.get(filename);
    if (fileInfo != null) {
      return fileInfo.dstorePorts.add(dstorePort);
    }
    return false;
  }

  /**
   * Mark a file's state as complete
   */
  public synchronized void markStoreComplete(String filename) {
    FileInfo fileInfo = files.get(filename);
    if (fileInfo != null) {
      fileInfo.state = FileState.STORE_COMPLETE;
    }
  }

  /**
   * Get the current state of a file
   */
  public synchronized FileState getFileState(String filename) {
    FileInfo fileInfo = files.get(filename);
    return fileInfo != null ? fileInfo.state : null;
  }

  /**
   * Get Dstores storing a specific file
   */
  public synchronized Set<Integer> getDstoresForFile(String filename) {
    FileInfo fileInfo = files.get(filename);
    return fileInfo != null ? new HashSet<>(fileInfo.dstorePorts) : Collections.emptySet();
  }

  /**
   * Get all complete files
   */
  public synchronized List<String> getCompleteFiles() {
    List<String> completeFiles = new ArrayList<>();
    for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
      if (entry.getValue().state == FileState.STORE_COMPLETE) {
        completeFiles.add(entry.getKey());
      }
    }
    return completeFiles;
  }

  /**
   * Remove a file from the index
   */
  public synchronized void removeFile(String filename) {
    files.remove(filename);
  }

  /**
   * Check if a file exists in the index
   */
  public synchronized boolean fileExists(String filename) {
    return files.containsKey(filename);
  }

  /**
   * Get file size
   */
  public synchronized int getFileSize(String filename) {
    FileInfo fileInfo = files.get(filename);
    return fileInfo != null ? fileInfo.filesize : -1;
  }

  /**
   * Remove a specific Dstore from a file's storage locations
   */
  public synchronized void removeDstoreFromFile(String filename, int dstorePort) {
    FileInfo fileInfo = files.get(filename);
    if (fileInfo != null) {
      fileInfo.dstorePorts.remove(dstorePort);
    }
  }

  /**
   * Get the number of Dstores storing a file
   */
  public synchronized int getReplicationCount(String filename) {
    FileInfo fileInfo = files.get(filename);
    return fileInfo != null ? fileInfo.dstorePorts.size() : 0;
  }

  /**
   * Start removing a file (set to REMOVE_IN_PROGRESS)
   */
  public synchronized void startFileRemoval(String filename) {
    FileInfo fileInfo = files.get(filename);
    if (fileInfo != null) {
      fileInfo.state = FileState.REMOVE_IN_PROGRESS;
    }
  }

  /**
   * Get files stored on a specific Dstore
   */
  public synchronized Set<String> getFilesOnDstore(int dstorePort) {
    Set<String> dstoreFiles = new HashSet<>();
    for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
      if (entry.getValue().dstorePorts.contains(dstorePort)) {
        dstoreFiles.add(entry.getKey());
      }
    }
    return dstoreFiles;
  }

  /**
   * Get Dstores storing a specific file
   */
  public synchronized List<Integer> getDstoresForFile(int dstorePort) {
    List<Integer> filesOnDstore = new ArrayList<>();
    for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
      if (entry.getValue().dstorePorts.contains(dstorePort)) {
        filesOnDstore.add(dstorePort);
      }
    }
    return filesOnDstore;
  }

  /**
   * Add a Dstore to the list of Dstores storing a file
   */
  public synchronized void addDstoreToFile(String filename, int dstorePort) {
    FileInfo fileInfo = files.get(filename);
    if (fileInfo != null) {
      fileInfo.dstorePorts.add(dstorePort);
    }
  }

  /**
   * Check if a specific Dstore stores a file
   */
  public synchronized boolean isDstoreStoringFile(String filename, int dstorePort) {
    FileInfo fileInfo = files.get(filename);
    return fileInfo != null && fileInfo.dstorePorts.contains(dstorePort);
  }

  /**
   * Get the total number of files across all Dstores
   */
  public synchronized int getTotalFileCount() {
    return files.size();
  }
}