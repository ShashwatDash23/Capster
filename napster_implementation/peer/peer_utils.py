import os
import glob
import sys
import socket


def get_local_ip():
    """
    Get the local IP address of the machine.
    :return: A string representing the local IP address.
    """
    try:
        # Create a dummy socket connection to determine the primary IP address
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))  # Connect to a public DNS server
            return s.getsockname()[0]
    except Exception:
        # Fallback to localhost if something goes wrong
        print("Warning: Could not determine the local IP address. Using localhost.")
        return "127.0.0.1"

def parse_peer_arguments(args):
    """
    Parses command-line arguments for the peer client.

    :param args: List of command-line arguments (excluding the script name).
    :return: A tuple containing:
             - server_ip:port (str): IP address of the server with port.
             - peer_ip:port (str): IP address of the peer with port.
             - files (list): List of .mp3 files to mount.
             - path_mapping (dict): Mapping of file names to absolute file paths.
    """
    # Default port for the server
    server_port = 50051
    peer_port = None
    path_mapping = {}
    server_ip = None

    if '-h' in args or '--help' in args:
        print("Usage:")
        print("  python peer.py -s <server_ip> -p <peer_port> [-d <directory>] [-f <file1> <file2> ...]")
        print("Arguments:")
        print("  -s <server_ip>         IP address of the server.")
        print("  -p <peer_port>         Port number for the peer.")
        print("  -d <directory>         Directory containing .mp3 files to mount.")
        print("  -f <file1> <file2>     One or more .mp3 files to mount.")
        sys.exit(0)
        
    # Parse flags and arguments
    i = 1
    while i < len(args):
        arg = args[i]
        if arg == '-s':
            if i + 1 >= len(args):
                raise ValueError("Error: -s flag requires a server IP address.")
            server_ip = args[i + 1]
            i += 2
        elif arg == '-p':
            if i + 1 >= len(args):
                raise ValueError("Error: -p flag requires a port number.")
            peer_port = args[i + 1]
            i += 2
        elif arg == '-d':
            if i + 1 >= len(args):
                raise ValueError("Error: -d flag requires a directory path.")
            directory = args[i + 1]
            if not os.path.isdir(directory):
                raise ValueError(f"Error: {directory} is not a valid directory.")
            # Add all .mp3 files in the directory
            for filepath in glob.glob(os.path.join(directory, "*.mp3")):
                absolute_path = os.path.abspath(filepath)
                file_name = os.path.basename(absolute_path)
                path_mapping[file_name] = absolute_path
            i += 2
        elif arg == '-f':
            if i + 1 >= len(args):
                raise ValueError("Error: -f flag requires at least one file.")
            i += 1
            # Collect files until the next flag or end of arguments
            while i < len(args) and not args[i].startswith('-'):
                filepath = os.path.abspath(args[i])
                if not filepath.endswith(".mp3"):
                    raise ValueError(f"Error: {args[i]} is not an .mp3 file.")
                file_name = os.path.basename(filepath)
                path_mapping[file_name] = filepath
                i += 1
        else:
            raise ValueError(f"Error: Unknown argument {arg}. Use -h or --help for usage information.")

    # Validate required arguments
    if not server_ip:
        raise ValueError("Error: Server IP address is required (-s).")
    if not peer_port:
        raise ValueError("Error: Peer port is required (-p).")
    if not path_mapping:
        print("Warning: No files specified. Use -d or -f to mount files.")

    return f"{server_ip}:{server_port}", f"{get_local_ip()}:{peer_port}", path_mapping
