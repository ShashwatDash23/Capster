import socket
import random
import grpc
import subprocess
import napster_pb2, napster_pb2_grpc
import numpy as np
from itertools import chain
from collections import defaultdict
import time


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
    
def remove_host(peer_address, file_index, dummy_peer_size, remote_host=False, file_name = None):
    """
    Removes a peer from the file index. If file_name is provided, only removes the peer from that file.
    :param peer_address: The address of the peer to remove.
    :param file_index: The file index to remove the peer from.
    :param remote_host: Whether the deletion is from a remote host. True means we don't send a request to the dummy peer.
    :param file_name: The name of the file to remove the peer from.
    :return: True if the peer was removed from the file index, False otherwise.
    """
    deleted_any = False
    for file, peers_dict in list(file_index.items()):
        if (not file_name or file == file_name) and peer_address in peers_dict:
            if not remote_host:
                # Delete the file from the dummy peer
                dummy_peer_address = [addr for addr in peers_dict[peer_address] if addr != peer_address][0]
                send_removal_request(dummy_peer_size, dummy_peer_address, file, file_index)
            if len(peers_dict.keys()) == 1: # TODO: handle deletion of dummy peer addresses from these lists
                del file_index[file]
            else:
                del file_index[file][peer_address]
            deleted_any = True
            print("Deleted file:", file, "from peer:", peer_address, "and dummy peer.")
            if file_name:
                return True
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
        subprocess.run(["bash", "init_dummy_peer.sh", get_local_ip(), str(dummy_peer_port)])#, capture_output=True, text=True)
        
        # Tries to contact the dummy peer, we don't move on until it's up
        channel = grpc.insecure_channel(dummy_address)
        stub = napster_pb2_grpc.DummyPeerStub(channel)
        while True:
            try:
                status = stub.Ping(napster_pb2.Empty())
                print("status: ", status.message)
                if status.message == napster_pb2.StatusType.SUCCESS:
                    print(f"The dummy peer has finally started at {dummy_address}")
                    break
            except Exception as e:
                # print(f"Error starting dummy peer server: {e}")
                time.sleep(0.5)
            
    except Exception as e:
        print(f"Error starting dummy peer server: {e}")
        
def send_duplication_request(dummy_peer_size, file_name, request_address, dummy_peer_capacity, file_index, dummy_peer_address, min_free_dummies = 1):
    """
    Sends a request to a dummy peer to duplicate a file.
    :param dummy_peer_size: The number of files each dummy peer currently has.
    :param file_name: The name of the file to duplicate.
    :param request_address: The address of the peer to request the file from.
    :param dummy_peer_capacity: Max capacity allowed per dummy peer.
    :param min_free_dummies: The minimum number of free dummy peers to maintain.
    :param dummy_peer_address: The address of the dummy peer to send the request to.
    """
    try:
        channel = grpc.insecure_channel(dummy_peer_address)
        stub = napster_pb2_grpc.DummyPeerStub(channel)
        status = stub.DuplicatePeerFile(napster_pb2.FileRequest(file_name=file_name, peer_address=request_address))
        if status.message == napster_pb2.StatusType.SUCCESS:
            dummy_peer_size[dummy_peer_address] = status.file_count
            file_index[file_name][request_address] += [dummy_peer_address]

            # If the number of free dummy peers is too low, we need to add a new one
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
        
def send_removal_request(dummy_peer_size, dummy_peer_address, file_name, file_index):
    """
    Sends a request to a dummy peer to remove a file.
    :param dummy_peer_size: The number of files each dummy peer currently has.
    :param dummy_peer_address: The address of the dummy peer who has to remove the file.
    :param file_name: The name of the file to remove.
    :param file_index: The file index which contains the addresses that have the file.
    """
    try:
        channel = grpc.insecure_channel(dummy_peer_address)
        stub = napster_pb2_grpc.DummyPeerStub(channel)
        status = stub.DeleteFile(napster_pb2.FileRequest(file_name=file_name))
        if status.message == napster_pb2.StatusType.SUCCESS:
            dummy_peer_size[dummy_peer_address] = status.file_count
            print(f"Removed file: {file_name} from dummy peer at {dummy_peer_address}")
        else:
            print(f"Failed to remove file: {file_name} from dummy peer at {dummy_peer_address}")
    except Exception as e:
        print(f"Error removing file from dummy peer: {e}")

def duplicate_at_dummy_peer(dummy_peer_size, file_name, request_address, dummy_peer_capacity, file_index, min_free_dummies = 1):
    """
    Deplicates the file at a dummy peer.
    :param dummy_peer_size: The number of files each dummy peer currently has.
    :param file_name: The name of the file to duplicate.
    :param request_address: The address of the peer to request the file (that you want to duplicate) from.
    :param dummy_peer_capacity: Max capacity allowed per dummy peer.
    :param min_free_dummies: The minimum number of free dummy peers to maintain.
    """
    weights = [
        max(dummy_peer_capacity - size, 0) for size in dummy_peer_size.values()
    ]

    print(weights)

    total_weight = sum(weights)
    probabilities = [weight / total_weight for weight in weights]
    epsilon = 1e-3
    nonzero_probabilities = sum([1 for prob in probabilities if prob > 0])
    zero_probabilities = len(probabilities) - nonzero_probabilities
    probabilities = [prob - epsilon * zero_probabilities/nonzero_probabilities if prob > epsilon else epsilon for prob in probabilities]

    print(probabilities)

    dummy_peer_addresses = list(dummy_peer_size.keys())
    ranked_dummy_peers = np.random.choice(dummy_peer_addresses, size=len(dummy_peer_addresses), replace=False, p=probabilities)
    
    for dummy_peer_address in ranked_dummy_peers:
        # check if the dummy peer is in file_index[file]
        if dummy_peer_address in list(chain(*file_index[file_name].values())): 
            continue
        else:
            print("Selecting dummy peer:", dummy_peer_address)
            send_duplication_request(dummy_peer_size, file_name, request_address, dummy_peer_capacity, file_index, dummy_peer_address, min_free_dummies)
            return
            
    # If all dummy peers already have the file name, force save the file to the first dummy peer
    dummy_peer_address = ranked_dummy_peers[0]
    send_removal_request(dummy_peer_size, dummy_peer_address, file_name, file_index)
    send_duplication_request(dummy_peer_size, file_name, request_address, dummy_peer_capacity, file_index, dummy_peer_address, min_free_dummies)
    
def proto_to_file_index(file_index_proto):
    """
    Converts a Protobuf FileIndex message to a defaultdict(lambda: defaultdict(list)).
    :param file_index_proto: The Protobuf FileIndex message.
    :return: A Python defaultdict(lambda: defaultdict(list)) representation of the file index.
    """
    file_index = defaultdict(lambda: defaultdict(list))

    # Access the `file_index` map directly
    for file_name, host_peers in file_index_proto.file_index.items():
        for peer_ip, peer_addresses in host_peers.peer_map.items():
            file_index[file_name][peer_ip].extend(peer_addresses.addresses)

    return file_index

def file_index_to_proto(file_index):
    """
    Converts a standard file_index format to a Protobuf map<string, HostPeers>.
    :param file_index: The standard file_index format.
    :return: A Protobuf map<string, HostPeers>.
    """
    proto_file_index_map = {}

    for file_name, host_peers in file_index.items():
        host_peers_proto = napster_pb2.HostPeers()

        for peer_ip, addresses in host_peers.items():
            peer_addresses_proto = napster_pb2.PeerAddresses()
            peer_addresses_proto.addresses.extend(addresses)

            # Add the PeerAddresses object to the peer_map
            host_peers_proto.peer_map[peer_ip].CopyFrom(peer_addresses_proto)

        # Add the HostPeers object directly to the map
        proto_file_index_map[file_name] = host_peers_proto

    return proto_file_index_map

def proto_to_dummy_peer_size(dummy_peer_size_proto):
    """
    Converts a Protobuf DummyPeerSize message to a defaultdict(int).
    :param dummy_peer_size_proto: The Protobuf DummyPeerSize message.
    :return: A Python defaultdict(int) representation of the dummy peer size.
    """
    dummy_peer_size = defaultdict(int)

    for dummy_peer, size in dummy_peer_size_proto.dummy_peers_index.items():
        dummy_peer_size[dummy_peer] = size

    return dummy_peer_size
