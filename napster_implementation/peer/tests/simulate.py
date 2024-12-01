import grpc
import threading
import time
import os, sys
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from napster_pb2 import FileRequest, FileUpdateRequest
from napster_pb2_grpc import PeerStub, NapsterServerStub
from peer_utils import parse_peer_arguments  # Assuming this exists for argument parsing
from peer import Peer  # Assuming your Peer class is in a file named peer.py
import time

# Simulate uploader peer
def uploader_peer():
    peer_address = "localhost:50060"
    file_path_mapping = {"rohit_small.mp3": os.path.abspath("rohit_small.mp3")}
    peer = Peer(peer_address, file_path_mapping)
    
    # Start the peer server
    threading.Thread(target=peer.serve).start()

    # Register with the broker
    peer.register_with_server()
    print(f"Uploader peer registered at {peer_address}")

# Simulate a downloader peer making a concurrent download request
def downloader_peer(peer_id):
    peer_address = f"localhost:{50061 + peer_id}"
    file_path_mapping = {}  # No files initially
    peer = Peer(peer_address, file_path_mapping)
    
    # Start the peer server
    threading.Thread(target=peer.serve).start()

    # Register with the broker
    peer.register_with_server()
    print(f"Downloader peer {peer_id} registered at {peer_address}")

    # Request the file from the broker
    # time.sleep(1)  # Allow the uploader to register first
    peer.request_file("rohit_small.mp3")
    print(f"Downloader peer {peer_id} requested file")

# Main simulation
def main():
    # Start the uploader peer
    uploader_thread = threading.Thread(target=uploader_peer)
    uploader_thread.start()
    time.sleep(10)  # Give the uploader some time to register

    # Start 10 downloader peers concurrently
    start_time = time.time()
    downloader_threads = []
    for i in range(20):
        if not os.path.exists(f"downloads_localhost:{50061 + i}"):
            os.makedirs(f"downloads_localhost:{50061 + i}")
            
        thread = threading.Thread(target=downloader_peer, args=(i,))
        downloader_threads.append(thread)
        thread.start()

    # Wait for all threads to complete
    uploader_thread.join()
    for thread in downloader_threads:
        thread.join()

    print(f"Time taken: {time.time() - start_time} seconds")

if __name__ == "__main__":
    main()
