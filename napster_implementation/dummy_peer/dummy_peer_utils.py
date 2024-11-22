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
    """
    # Default port for the server
    # TODO: maybe pass the server IP and port together as a single argument
    server_ip = None
    server_port = 50051
    peer_port = None

    if '-h' in args or '--help' in args:
        print("Usage:")
        print("  python peer.py -s <server_ip> -p <peer_port>")
        print("Arguments:")
        print("  -s <server_ip>         IP address of the server.")
        print("  -p <peer_port>         Port number for the peer.")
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
        else:
            raise ValueError(f"Error: Unknown argument {arg}. Use -h or --help for usage information.")

    # Validate required arguments
    if not server_ip:
        raise ValueError("Error: Server IP address is required (-s).")
    if not peer_port:
        raise ValueError("Error: Peer port is required (-p).")

    return f"{server_ip}:{server_port}", f"{get_local_ip()}:{peer_port}"
