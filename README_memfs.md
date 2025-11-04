# MemFS - FUSE-based In-Memory Filesystem

A FUSE (Filesystem in Userspace) implementation that creates an in-memory filesystem using the cgofuse library for Go.

## Overview

This project implements a simple in-memory filesystem that can be mounted as a regular directory on Linux systems. All file operations are performed in memory, making it fast for temporary storage and testing purposes.

## Prerequisites

### Linux Requirements

Before compiling the project, you need to install the FUSE development headers:

```bash
sudo apt update && sudo apt install -y libfuse-dev
```

### Windows Requirements

For Windows usage, you need to install WinFsp (Windows File System Proxy):

1. Download and install [WinFsp](https://winfsp.dev/rel/) from the official website
2. Restart your system after installation
3. Use the cross-compiled `memfs.exe` executable

### Go Dependencies

The project uses the cgofuse library, which will be automatically downloaded when building:

```bash
go mod tidy
```

## Compilation

### Building on Linux

1. Ensure you have Go installed (version 1.16 or later recommended)
2. Install the FUSE development headers (see Prerequisites)
3. Build the project:

```bash
go build -o memfs src/memfs.go
```

This will create an executable named `memfs` in the current directory.

### Cross-Compilation for Windows

You can also build a Windows executable from Linux:

```bash
GOOS=windows GOARCH=amd64 go build -o memfs.exe src/memfs.go
```

This creates `memfs.exe` that can run on Windows systems with WinFsp installed.

**Note**: To use FUSE on Windows, you need to install [WinFsp](https://winfsp.dev/) first.

## Usage

### Starting the Filesystem

To mount the in-memory filesystem:

```bash
# Create a mount point directory if it doesn't exist
mkdir -p mnt

# Mount the filesystem in foreground mode (recommended for testing)
./memfs -f mnt
```

**Options:**

- `-f`: Run in foreground mode (shows debug output and keeps terminal active)
- Without `-f`: Run in background mode (daemon mode)

### Using the Filesystem

Once mounted, you can use the `mnt/` directory like any regular directory:

```bash
# Create files
echo "Hello World" > mnt/test.txt

# Create directories
mkdir mnt/testdir

# List contents
ls -la mnt/

# Read files
cat mnt/test.txt
```

### Stopping the Filesystem

There are several ways to unmount the filesystem:

#### Method 1: Interrupt (if running in foreground)

If you started memfs with the `-f` flag, simply press `Ctrl+C` in the terminal.

#### Method 2: Using fusermount3

```bash
fusermount3 -u mnt
```

#### Method 3: Using fusermount (older systems)

```bash
fusermount -u mnt
```

#### Method 4: Kill the process (if running in background)

```bash
# Find the process ID
ps aux | grep memfs

# Kill the process (replace XXXX with actual PID)
kill XXXX
```

## Troubleshooting

### Common Issues

1. **"Transport endpoint is not connected"**: The filesystem process has died. Unmount and restart.
2. **"Device or resource busy"**: Close all programs accessing the mount directory before unmounting.
3. **"Permission denied"**: Ensure you have proper permissions and FUSE is installed correctly.

### Unmount Errors

If you get errors like "entry not found in /etc/mtab" when unmounting, this is usually normal and indicates the filesystem was already unmounted or the process has ended.

### Debug Mode

Run with the `-f` flag to see debug output and monitor filesystem operations in real-time.

## Project Structure

```
.
├── src/
│   └── memfs.go          # Main FUSE filesystem implementation
├── go.mod                # Go module definition
├── go.sum                # Go dependencies
└── README_memfs.md       # This file
```

## Technical Details

- **Language**: Go
- **FUSE Library**: cgofuse v1.6.0
- **Filesystem Type**: In-memory (volatile)
- **Platform**: Linux (with FUSE support)
- **Concurrency**: Thread-safe operations with mutex synchronization

## License

This project is based on the cgofuse examples and follows the same licensing terms.
