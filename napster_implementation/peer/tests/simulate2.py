import grpc
import time
import os
import sys
import threading
from statistics import mean

sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from napster_pb2 import FileRequest, FileUpdateRequest
from napster_pb2_grpc import PeerStub, NapsterServerStub
from peer_utils import parse_peer_arguments  # Assuming this exists for argument parsing
from peer import Peer  # Assuming your Peer class is in a file named peer.py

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

# Simulate a downloader peer making sequential download requests
def downloader_peer(total_requests, request_interval):
    peer_address = "localhost:50061"
    file_path_mapping = {}  # No files initially
    peer = Peer(peer_address, file_path_mapping)

    if not os.path.exists(f"downloads_{peer_address}"):
        os.makedirs(f"downloads_{peer_address}")
    
    # Start the peer server
    threading.Thread(target=peer.serve).start()

    # Register with the broker
    peer.register_with_server()
    print(f"Downloader peer registered at {peer_address}")

    # Perform 1000 sequential requests
    failed_requests = 0
    response_times = []

    for i in range(total_requests):
        if i % 10 == 0:
            print(f"Making request {i}...")
        start_time = time.time()
        try:
            peer.request_file("rohit_small.mp3")
            response_time = time.time() - start_time
            response_times.append(response_time)
            print(f"Request successfully completed in {response_time:.2f} seconds")
        except Exception as e:
            failed_requests += 1
            print(f"Request failed: {e}")

        time.sleep(request_interval)  # Wait before next request

    # Return the metrics for reporting
    return failed_requests, response_times

# Main simulation
def main():
    total_requests = 100  # Number of requests to make
    request_interval = 0.5  # Interval between requests (in seconds)

    # Start the uploader peer
    print("Starting uploader peer...")
    uploader_peer()
    time.sleep(10)  # Allow the uploader to register before starting downloaders

    print("\nStarting downloader peers...")
    # Perform sequential requests for the downloader
    start_time = time.time()
    failed_requests, response_times = downloader_peer(total_requests, request_interval)

    # Report metrics
    avg_response_time = mean(response_times) if response_times else None

    print("\n--- Metrics Report ---")
    print(f"Total failed requests: {failed_requests}")
    print(f"Average response time: {avg_response_time:.2f} seconds" if avg_response_time is not None else "No successful requests.")
    print(f"Total simulation time: {time.time() - start_time:.2f} seconds")

if __name__ == "__main__":
    main()
