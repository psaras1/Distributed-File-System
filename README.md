# Distributed File System

A Java-based distributed storage system developed as coursework for COMP2207 Distributed Systems and Networks.

## Overview

This project implements a distributed storage system with the following key components:

- **Controller**: Orchestrates operations across the system and maintains an index of stored files
- **Dstores (Data Stores)**: Handle the actual storage of files, with replication for fault tolerance
- **Client**: A provided interface for interacting with the system

Files stored in the system are replicated R times across different Dstores, ensuring availability even when some Dstores fail.

## System Architecture

- The system uses TCP connections for all communication
- Dstores establish persistent connections with the Controller upon startup
- The Controller tracks file locations and manages replication
- Files are evenly distributed among available Dstores
- Rebalance operations ensure files are properly replicated when Dstores join or leave

## Features

- **Store**: Upload files to the distributed system with R-way replication
- **Load**: Retrieve files from any available Dstore
- **List**: View all files currently stored in the system
- **Remove**: Delete files from all Dstores
- **Rebalance**: Automatically redistribute files when Dstores join or leave

## Running the System

### Controller
```
java Controller cport R timeout rebalance_period
```
- `cport`: Controller port number
- `R`: Replication factor
- `timeout`: Operation timeout in milliseconds
- `rebalance_period`: Time between rebalance operations in seconds

### Dstore
```
java Dstore port cport timeout file_folder
```
- `port`: Dstore port number
- `cport`: Controller port number
- `timeout`: Operation timeout in milliseconds
- `file_folder`: Directory to store files

### Client
```
java Client cport timeout
```
- `cport`: Controller port number
- `timeout`: Operation timeout in milliseconds

## Implementation Details

- **Thread Management**: Each connection is handled in a separate thread
- **Timeout Handling**: Operations have timeouts to handle network failures
- **Failure Detection**: The system detects and handles Dstore failures
- **Concurrency Control**: Properly synchronizes access to shared resources

## Protocols

The system uses a text-based protocol for most messages:
- `JOIN` - Dstore joining the system
- `STORE`, `LOAD`, `LIST`, `REMOVE` - Basic file operations
- `REBALANCE` - Redistribution of files

## License

This project is an academic coursework assignment and not licensed for redistribution.
