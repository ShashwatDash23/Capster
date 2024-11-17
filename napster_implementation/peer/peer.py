import grpc
from concurrent import futures
import threading
import os, sys
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
import napster_pb2, napster_pb2_grpc

class Peer(napster_pb2_grpc.PeerServicer):
    def __init__(self, server_address, peer_address, files):
        self.server_address = server_address
        self.peer_address = peer_address
        self.files = {file_name: f"./{file_name}" for file_name in files}

    # Peer gRPC Servicer Implementation
    def GetFile(self, request, context):
        if request.file_name in self.files:
            print("Sending file:", request.file_name, "to peer:", request.peer_address)
            with open(self.files[request.file_name], "rb") as f:
                while chunk := f.read(1024):
                    yield napster_pb2.FileDataChunk(content=chunk)
            return
        context.abort(grpc.StatusCode.NOT_FOUND, "File not found")

    # Methods for interacting with the central server
    def register_with_server(self):
        channel = grpc.insecure_channel(self.server_address)
        stub = napster_pb2_grpc.NapsterServerStub(channel)
        response = stub.RegisterPeer(
            napster_pb2.PeerInfo(address=self.peer_address, files=list(self.files.keys()))
        )
        print(f"Server response: {response.message}")

    def update_files(self, added_files, removed_files):
        channel = grpc.insecure_channel(self.server_address)
        stub = napster_pb2_grpc.NapsterServerStub(channel)
        response = stub.UpdateFiles(
            napster_pb2.FileUpdateRequest(
                address=self.peer_address, added_files=added_files, removed_files=removed_files
            )
        )
        print(f"Server response: {response.message}")

    def deregister_from_server(self):
        channel = grpc.insecure_channel(self.server_address)
        stub = napster_pb2_grpc.NapsterServerStub(channel)
        response = stub.DeregisterPeer(napster_pb2.PeerInfo(address=self.peer_address, files=[]))
        print(f"Server response: {response.message}")

    # Methods for interacting with other peers
    def request_file(self, file_name):
        channel = grpc.insecure_channel(self.server_address)
        stub = napster_pb2_grpc.NapsterServerStub(channel)
        file_response = stub.GetFileOwner(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address))
        if file_response.peer_address:
            print(f"File '{file_name}' found at {file_response.peer_address}")
            self.download_file(file_response.peer_address, file_name)
        else:
            print(f"File '{file_name}' not found on the network")

    def download_file(self, peer_address, file_name):
        channel = grpc.insecure_channel(peer_address)
        stub = napster_pb2_grpc.PeerStub(channel)
        try:
            with open(f"downloaded_{file_name}", "wb") as f:
                print(f"Downloading file '{file_name}'...")
                for chunk in stub.GetFile(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address)):
                    f.write(chunk.content)
            print(f"File '{file_name}' downloaded successfully")
        except grpc.RpcError as e:
            print(f"Failed to download file: {e.details()}")

    # Start the peer server
    def serve(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        napster_pb2_grpc.add_PeerServicer_to_server(self, server)
        server.add_insecure_port(self.peer_address)
        print(f"Peer is listening on {self.peer_address}")
        server.start()
        server.wait_for_termination()


if __name__ == "__main__":
    import sys

    # Example usage
    if len(sys.argv) < 3:
        print("Usage: python peer.py <peer_port> <file1> <file2> ...")
        sys.exit(1)

    # Configuration
    server_address = "localhost:50051"
    peer_port = sys.argv[1]
    peer_address = f"localhost:{peer_port}"
    files = sys.argv[2:]  # Files provided as arguments

    # Create Peer instance
    peer = Peer(server_address, peer_address, files)

    # Register with server
    peer.register_with_server()

    # Start the peer server in a separate thread
    threading.Thread(target=peer.serve).start()

    # Allow the peer to make requests interactively
    while True:
        print("\nOptions:")
        print("1. Request a file")
        print("2. Add a file")
        print("3. Remove a file")
        print("4. Exit")
        choice = input("Enter your choice: ")

        if choice == "1":
            file_name = input("Enter the name of the file to request: ")
            peer.request_file(file_name)
        elif choice == "2":
            file_name = input("Enter the name of the file to add: ")
            peer.files[file_name] = f"./{file_name}"
            peer.update_files(added_files=[file_name], removed_files=[])
        elif choice == "3":
            file_name = input("Enter the name of the file to remove: ")
            if file_name in peer.files:
                del peer.files[file_name]
                peer.update_files(added_files=[], removed_files=[file_name])
            else:
                print("File not found in peer's file list.")
        elif choice == "4":
            peer.deregister_from_server()
            print("Exiting...")
            sys.exit(0)
        else:
            print("Invalid choice. Please try again.")
