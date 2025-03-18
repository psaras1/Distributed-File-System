import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class FileIndex {
  private final ConcurrentHashMap<String, FileInfo> files;

  public FileIndex() {
    this.files = new ConcurrentHashMap<>();
  }

  public void addFile(String filename, int filesize) {
    files.put(filename, new FileInfo(filename, filesize));
  }

  public boolean addDstoreForFile(String filename, int port) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.dstorePorts.add(Integer.valueOf(port));
      return true;
    }
    return false;
  }

  public void markStoreComplete(String filename) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.state = FileState.STORE_COMPLETE;
    }
  }

  public FileState getFileState(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.state : null;
  }

  public Set<Integer> getDstoresForFile(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? new HashSet<>(info.dstorePorts) : Collections.emptySet();
  }

  public List<String> getCompleteFiles() {
    List<String> completeFiles = new ArrayList<>();
    for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
      if (entry.getValue().state == FileState.STORE_COMPLETE) {
        completeFiles.add(entry.getKey());
      }
    }
    return completeFiles;
  }

  public void removeFile(String filename) {
    files.remove(filename);
  }

  public boolean fileExists(String filename) {
    return files.containsKey(filename);
  }

  public int getFileSize(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.filesize : -1;
  }

  public void removeDstoreFromFile(String filename, int port) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.dstorePorts.remove(Integer.valueOf(port));
    }
  }

  public int getReplicationCount(String filename) {
    FileInfo info = files.get(filename);
    return info != null ? info.dstorePorts.size() : 0;
  }

  public void startFileRemoval(String filename) {
    FileInfo info = files.get(filename);
    if (info != null) {
      info.state = FileState.REMOVE_IN_PROGRESS;
    }
  }

  class FileInfo {
    private final String filename;
    final int filesize;
    private final Set<Integer> dstorePorts;
    private FileState state;

    public FileInfo(String filename, int filesize) {
      this.filename = filename;
      this.filesize = filesize;
      this.dstorePorts = new HashSet<>();
      this.state = FileState.STORE_IN_PROGRESS;
    }
  }

  enum FileState {
    STORE_IN_PROGRESS,
    STORE_COMPLETE,
    REMOVE_IN_PROGRESS
  }
}