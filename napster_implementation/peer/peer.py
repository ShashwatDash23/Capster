import grpc
from concurrent import futures
import threading
import os, sys
import random
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from peer_utils import parse_peer_arguments
import napster_pb2, napster_pb2_grpc

class Peer(napster_pb2_grpc.PeerServicer):
    def __init__(self, peer_address, file_path_mapping, lb_address):
        # self.server_address = server_address
        self.peer_address = peer_address
        self.file_path_mapping = file_path_mapping
        self.downloads_folder = f"downloads_{peer_address}"
        self.brokers_persistent_storage = f"brokers_{peer_address}.txt"
        self.load_balancer_address = lb_address
        self.broker_address = None
        self.backup_broker_address = None
        self.broker_channel = None
        self.broker_stub = None

    def Ping(self, request, context):
        """
        Dummy ping function to check if the server is up
        :param request: Request object
        :param context: Context object
        :return: Status message indicating the success of the operation
        """
        return napster_pb2.Status(message=napster_pb2.StatusType.SUCCESS)

    def get_broker_address(self):
        """
        Fetch the broker address from the load balancer using round-robin.
        :return: The broker address assigned by the load balancer
        """
        channel = grpc.insecure_channel(self.load_balancer_address)
        stub = napster_pb2_grpc.LoadBalancerStub(channel)
        response = stub.GetBrokerForRequest(napster_pb2.PeerInfo(address=self.peer_address))
        if response.status == napster_pb2.StatusType.SUCCESS:
            brokers = response.addresses
            self.broker_address = brokers[0]
            self.backup_broker_address = brokers[1]
            print(f"Peer {self.peer_address} assigned broker {self.broker_address} and backup broker {self.backup_broker_address}")
            with open(self.brokers_persistent_storage, "w") as f:
                f.write(f"{self.broker_address}\n{self.backup_broker_address}")
            return self.broker_address
        else: # TODO: possibly add a default broker address
            raise Exception("Failed to fetch broker address from load balancer")

    # Peer gRPC Servicer Implementation
    def GetFile(self, request, context):
        """
        Send the requested file to the peer
        :param request: Request object containing the file name and peer address
        :param context: Context object
        :return: FileDataChunk object containing the file content
        """
        # print("hi: ", request.peer_address)
        try:
            if request.file_name in self.file_path_mapping:
                print("Sending file:", request.file_name, "to peer:", request.peer_address)
                with open(self.file_path_mapping[request.file_name], "rb") as f:
                    while chunk := f.read(1024):
                        yield napster_pb2.FileDataChunk(content=chunk)
                return
            else:
                context.abort(grpc.StatusCode.NOT_FOUND, "File not found")
        except Exception as e:
            context.abort(grpc.StatusCode.INTERNAL, f"Failed to send file: {e}")

    # Methods for interacting with the central server
    def register_with_server(self):
        """
        Register the peer with the central server
        :return: None
        """
        try:
            self.get_broker_address()
            self.broker_channel = grpc.insecure_channel(self.broker_address)
            self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
            response = self.broker_stub.RegisterPeer(
                napster_pb2.PeerInfo(address=self.peer_address, files=list(self.file_path_mapping.keys()))
            )
            if response.success:
                print("Registered successfully")
            else:
                print(f"Failed to register: {response.message}")
                self.file_path_mapping = {}
        except Exception as e:
            print(f"Failed to register with server: {e}")
            self.file_path_mapping = {}

    def update_files(self, added_files, removed_files):
        """
        Send an update to the central server about the files added and removed by the peer
        :param added_files: List of files added by the peer
        :param removed_files: List of files removed by the peer
        :return: None
        """
        # TODO: Check if the files are actually present in the directory
        try:
            response = self.broker_stub.UpdateFiles(
                napster_pb2.FileUpdateRequest(
                    address=self.peer_address, added_files=added_files, removed_files=removed_files
                )
            )
            print(f"Server response: {response.message}")
        except:
            # if the initial call fails, try to get another broker. If that fails, then use the backup broker
            try:
                print('hi')
                self.broker_address = self.get_broker_address()
                print("Broker address: ", self.broker_address)
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                response = self.broker_stub.UpdateFiles(
                    napster_pb2.FileUpdateRequest(
                        address=self.peer_address, added_files=added_files, removed_files=removed_files
                    )
                )
                print(f"Server response: {response.message}")
            except Exception as e:
                # add the backup broker thingy
                self.broker_address = self.backup_broker_address
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                response = self.broker_stub.UpdateFiles(
                    napster_pb2.FileUpdateRequest(
                        address=self.peer_address, added_files=added_files, removed_files=removed_files
                    )
                )

    def deregister_from_server(self):
        """
        Deregister the peer from the central server
        :return: None
        """
        try:
            response = self.broker_stub.DeregisterPeer(napster_pb2.PeerInfo(address=self.peer_address, files=[]))
            print(f"Server response: {response.message}")
        except:
            try:
                self.broker_address = self.get_broker_address()
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                response = self.broker_stub.DeregisterPeer(napster_pb2.PeerInfo(address=self.peer_address, files=[]))
                print(f"Server response: {response.message}")
            except Exception as e:
                self.broker_address = self.backup_broker_address
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                response = self.broker_stub.DeregisterPeer(napster_pb2.PeerInfo(address=self.peer_address, files=[]))
                print(f"Server response: {response.message}")

    # Methods for interacting with other peers
    # TODO: change function name probably since its get file owners
    def request_file(self, file_name):
        """
        Request a file from the network and get the FileOwner from the central server
        :param file_name: The name of the file to request
        :return: None
        """
        try:
            file_response = self.broker_stub.GetFileOwner(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address))
        except:
            try:
                self.broker_address = self.get_broker_address()
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                file_response = self.broker_stub.GetFileOwner(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address))
            except Exception as e:
                self.broker_address = self.backup_broker_address
                self.broker_channel = grpc.insecure_channel(self.broker_address)
                self.broker_stub = napster_pb2_grpc.NapsterServerStub(self.broker_channel)
                file_response = self.broker_stub.GetFileOwner(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address))
        finally:
            if file_response.peer_addresses:
                print(f"File '{file_name}' found at {file_response.peer_addresses}")
                idx = random.randint(0, len(file_response.peer_addresses) - 1)
                # idx = 0
                self.download_file(file_response.peer_addresses[idx], file_name, file_response.is_dummy[idx])   
            else:
                print(f"File '{file_name}' not found on the network")

    def download_file(self, peer_address, file_name, is_dummy):
        """
        Download a file from a peer
        :param peer_address: The address of the peer to download the file from
        :param file_name: The name of the file to download
        :return: None
        """
        channel = grpc.insecure_channel(peer_address)
        if is_dummy:
            stub = napster_pb2_grpc.DummyPeerStub(channel)
            print("Connecting to dummy peer...")
        else:
            stub = napster_pb2_grpc.PeerStub(channel)
            
        try:
            with open(os.path.join(self.downloads_folder, file_name), "wb") as f:
                print(f"Downloading file '{file_name}'...")
                for chunk in stub.GetFile(napster_pb2.FileRequest(file_name=file_name, peer_address=self.peer_address)):
                    f.write(chunk.content)
            print(f"File '{file_name}' downloaded successfully")
        except grpc.RpcError as e:
            print(f"Failed to download file: Peer {peer_address} is unreachable. Please try again in a few seconds.")

    # Start the peer server
    def serve(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        napster_pb2_grpc.add_PeerServicer_to_server(self, server)
        server.add_insecure_port(self.peer_address)
        server.start()
        server.wait_for_termination()


if __name__ == "__main__":

    # Configuration
    try:
        peer_address, file_path_mapping, lb_address = parse_peer_arguments(sys.argv)
        print(f"Peer address: {peer_address}")
        print(f"Files: {list(file_path_mapping.keys())}")
        print()
    except ValueError as e:
        print(str(e))
        sys.exit(1)

    # Create Peer instance
    peer = Peer(peer_address, file_path_mapping, lb_address)

    # Start the peer server in a separate thread
    threading.Thread(target=peer.serve).start()

    # Register with server
    peer.register_with_server()
    
    # Allow the peer to make requests interactively
    while True:
        print("\nOptions:")
        print("1. Request a file")
        print("2. Add a file")
        print("3. Remove a file")
        print("4. Exit")
        choice = input("Enter your choice: ")

        if choice == "1":
            # Make a directory to store downloaded files if it doesn't exist
            if not os.path.exists(peer.downloads_folder):
                os.makedirs(peer.downloads_folder)
            file_name = input("Enter the name of the file to request: ")
            peer.request_file(file_name)
        elif choice == "2":
            file_path = input("Enter the name of the file to add: ")
            file_name = os.path.basename(file_path)
            peer.file_path_mapping[file_name] = os.path.abspath(file_path)
            peer.update_files(added_files=[file_name], removed_files=[])
        elif choice == "3":
            file_path = input("Enter the name of the file to remove: ")
            file_name = os.path.basename(file_path)
            if file_name in peer.file_path_mapping:
                del peer.file_path_mapping[file_name]
                peer.update_files(added_files=[], removed_files=[file_name])
            else:
                print("File not found in peer's file list.")
        elif choice == "4":
            peer.deregister_from_server()
            print("Exiting...")
            sys.exit(0)
        else:
            print("Invalid choice. Please try again.")
