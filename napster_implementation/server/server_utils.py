import socket
import random
import grpc
import subprocess
import napster_pb2, napster_pb2_grpc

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

def get_free_port():
    """
    Returns an available port number.
    :return: The port number
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('', 0))  # Bind to an available port
        return s.getsockname()[1]  # Return the port number
    
def remove_host(peer_address, file_index, file_name = None):
    """
    Removes a peer from the file index. If file_name is provided, only removes the peer from that file.
    :param peer_address: The address of the peer to remove.
    :param file_index: The file index to remove the peer from.
    :param file_name: The name of the file to remove the peer from.
    :return: True if the peer was removed from the file index, False otherwise.
    """
    deleted_any = False
    for file, peer_addresses in list(file_index.items()):
        if (not file_name or file == file_name) and peer_address in peer_addresses:
            if len(peer_addresses) == 1:
                del file_index[file]
            else:
                peer_addresses.remove(peer_address)
            deleted_any = True
            print("Deleted file:", file, "from peer:", peer_address)
            if file_name: 
                return True # purely an optimizationw
    return deleted_any

def add_new_dummy_peer(dummy_peer_size):
    """
    Adds a new dummy peer.
    :param dummy_peer_size: The number of files the dummy peer currently has.
    :param dummy_peer_capacity: The capacity of the dummy peer.
    """
    try:
        dummy_peer_port = get_free_port()
        dummy_address = f"{get_local_ip()}:{str(dummy_peer_port)}"
        dummy_peer_size[dummy_address] = 0
        subprocess.Popen(["bash", "init_dummy_peer.sh", get_local_ip(), str(dummy_peer_port)])
        print(f"Started dummy peer server on port {dummy_peer_port}")
    except Exception as e:
        print(f"Error starting dummy peer server: {e}")

def replicate_at_dummy_peer(dummy_peer_size, file_name, request_address, dummy_peer_capacity, file_index, min_free_dummies = 1):
    """
    Replicates the file at a dummy peer.
    :param dummy_peer_size: The number of files each dummy peer currently has.
    :param file_name: The name of the file to replicate.
    :param request_address: The address of the peer to request the file from.
    :param dummy_peer_capacity: Max capacity allowed per dummy peer.
    :param min_free_dummies: The minimum number of free dummy peers to maintain.
    """
    try:

        weights = [
            max(dummy_peer_capacity - size, 0) for size in dummy_peer_size.values()
        ]

        print(weights)

        total_weight = sum(weights)
        probabilities = [weight / total_weight for weight in weights]

        print(probabilities)

        dummy_peer_addresses = list(dummy_peer_size.keys())
        dummy_peer_address = random.choices(dummy_peer_addresses, probabilities)[0]
        print("Selected dummy peer:", dummy_peer_address)

        channel = grpc.insecure_channel(dummy_peer_address)
        stub = napster_pb2_grpc.DummyPeerStub(channel)
        status = stub.DuplicatePeerFile(napster_pb2.FileRequest(file_name=file_name, peer_address=request_address))
        if status.message == napster_pb2.StatusType.SUCCESS:
            dummy_peer_size[dummy_peer_address] += 1
            file_index[file_name] += [dummy_peer_address]
            
            free_dummies = sum([1 for size in dummy_peer_size.values() if size < dummy_peer_capacity])
            if free_dummies <= min_free_dummies:
                try:
                    add_new_dummy_peer(dummy_peer_size)
                except Exception as e:
                    print(f"Error starting dummy peer server: {e}")

            print(f"Sent file: {file_name} to dummy peer at {dummy_peer_address}")
        else:
            print(f"Failed to send file: {file_name} to dummy peer at {dummy_peer_address}")
    except Exception as e:
        print(f"Error sending file to dummy peer: {e}")