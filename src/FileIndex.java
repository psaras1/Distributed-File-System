import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class FileIndex {
  private final ConcurrentHashMap<String, FileInfo> files;

  public FileIndex() {
    this.files = new ConcurrentHashMap<>();
  }

  public synchronized void addFile(String filename, int filesize) {
    files.put(filename, new FileInfo(filename, filesize));
    System.out.println("Added file to index: " + filename + " (" + filesize + " bytes)");
  }

  public synchronized boolean addDstoreForFile(String filename, int port) {
    FileInfo info = files.get(filename);
    if (info != null) {
      boolean added = info.dstorePorts.add(Integer.valueOf(port));
      if (added) {
        System.out.println("Added Dstore " + port + " for file " + filename +
            " (total Dstores: " + info.dstorePorts.size() + ")");
      }
      return true;
    }
    return false;
  }

  public synchronized void markStoreComplete(String filename) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.state = FileState.STORE_COMPLETE;
      System.out.println("Marked file as STORE_COMPLETE: " + filename);
    }
  }

  public synchronized FileState getFileState(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.state : null;
  }

  public synchronized Set<Integer> getDstoresForFile(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? new HashSet<>(info.dstorePorts) : Collections.emptySet();
  }

  public synchronized List<String> getCompleteFiles() {
    List<String> completeFiles = new ArrayList<>();
    for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
      if (entry.getValue().state == FileState.STORE_COMPLETE) {
        completeFiles.add(entry.getKey());
      }
    }
    return completeFiles;
  }

  public synchronized List<String> getAllFiles() {
    return new ArrayList<>(files.keySet());
  }

  public synchronized void removeFile(String filename) {
    files.remove(filename);
    System.out.println("Removed file from index: " + filename);
  }

  public synchronized boolean fileExists(String filename) {
    return files.containsKey(filename);
  }

  public synchronized int getFileSize(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.filesize : -1;
  }

  public synchronized void removeDstoreFromFile(String filename, int port) {
    FileInfo info = files.get(filename);
    if (info != null) {
      boolean removed = info.dstorePorts.remove(Integer.valueOf(port));
      if (removed) {
        System.out.println("Removed Dstore " + port + " from file " + filename +
            " (remaining Dstores: " + info.dstorePorts.size() + ")");
      }
    }
  }

  public synchronized int getReplicationCount(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.dstorePorts.size() : 0;
  }

  public synchronized void startFileRemoval(String filename) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.state = FileState.REMOVE_IN_PROGRESS;
      System.out.println("Marked file as REMOVE_IN_PROGRESS: " + filename);
    }
  }

  // Static inner class to avoid implicit reference to the outer class
  static class FileInfo {
    private final String filename;
    final int filesize;
    private final Set<Integer> dstorePorts;
    private FileState state;

    public FileInfo(String filename, int filesize) {
      this.filename = filename;
      this.filesize = filesize;
      this.dstorePorts = Collections.synchronizedSet(new HashSet<>());
      this.state = FileState.STORE_IN_PROGRESS;
    }
  }

  enum FileState {
    STORE_IN_PROGRESS,
    STORE_COMPLETE,
    REMOVE_IN_PROGRESS
  }
}