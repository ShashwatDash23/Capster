import grpc
from concurrent import futures
import os, sys
import subprocess
from collections import defaultdict
import random
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from server_utils import *
import napster_pb2, napster_pb2_grpc

class NapsterServerServicer(napster_pb2_grpc.NapsterServerServicer):
    def __init__(self, address="localhost:50051"):
        self.file_index = defaultdict(lambda: defaultdict(list))  # Maps file name to host peer IP:Port address(es) which are mapped to the peers that have the file
        self.dummy_peer_size = defaultdict(int) # Maps dummy peer IP:Port address to the number of files it has
        self.address = address
        self.dummy_peer_capacity = 2
        self.min_free_dummies = 1

        print("The broker address is: ", self.address)

        # Start the dummy peer servers
        for _i in range(2):
            try:
                add_new_dummy_peer(self.dummy_peer_size)
            except Exception as e:
                print(f"Error starting dummy peer server: {e}")

    def RegisterPeer(self, request, context):
        """
        Register the peer with the server
        :param request: Request object containing the peer address and files it has
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        # Check if the request address is already a key in any of the file_index dictionaries
        print("We are at register peer")
        for file in request.files:
            if request.address in self.file_index[file]:
                print(f"File '{file}' already exists in the server")
                return napster_pb2.ServerResponse(success=False, message=f"File '{file}' already exists in the server")
        
        # Files not present, so add them
        for file in request.files:
            self.file_index[file][request.address] += [request.address]
            print("Received file:", file, "from peer:", request.address)
            duplicate_at_dummy_peer(self.dummy_peer_size, file, request.address, self.dummy_peer_capacity, self.file_index, self.min_free_dummies)
            print("Dummy peer size: ", self.dummy_peer_size)
        return napster_pb2.ServerResponse(success=True, message="Registered successfully")

    def GetFileOwner(self, request, context):
        """
        Get the owner of the files
        :param request: Request object containing the file name
        :param context: Context object
        :return: FileResponse object containing the peer addresses of the owners and message
        """
        if request.file_name in self.file_index:
            # Get the list of all peers that have the file
            peer_addresses = set()
            for sublist in self.file_index[request.file_name].values():
                peer_addresses.update(sublist)
            peer_addresses = list(peer_addresses) 
            
            is_dummy = [True if peer_address in self.dummy_peer_size else False for peer_address in peer_addresses]
            print("Sending owners of file: ", request.file_name, "to peer: ", request.peer_address, "is_dummy: ", is_dummy, "owners: ", peer_addresses)
            return napster_pb2.FileResponse(peer_addresses=peer_addresses, message="File found", is_dummy=is_dummy)
        return napster_pb2.FileResponse(peer_addresses="", message="File not found")

    def UpdateFiles(self, request, context):
        """
        Update the files of the peer
        :param request: Request object containing the peer address, added files and removed files
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        # TODO: handle updating files

        if not request.removed_files:
            # Check if any of the files to be added have already been added by the same peer before
            for file in request.added_files:
                if request.address in self.file_index[file]:
                    print(f"File '{file}' already exists in the server")
                    return napster_pb2.ServerResponse(success=False, message=f"File '{file}' already exists in the server")

            for file in request.added_files:
                self.file_index[file][request.address] += [request.address]
                print("Received file:", file, "from peer:", request.address)
                duplicate_at_dummy_peer(self.dummy_peer_size, file, request.address, self.dummy_peer_capacity, self.file_index, self.min_free_dummies)
                print("Dummy peer size: ", self.dummy_peer_size)
            return napster_pb2.ServerResponse(success=True, message=f"Files: {request.added_files} have been added successfully.")
    
        # Check if any of the files to be removed are not present 
        for file in request.removed_files:
            if file not in self.file_index:
                print(f"Could not remove file '{file}' because it isn't there")
                return napster_pb2.ServerResponse(success=False, message=f"Could not remove file '{file}' because it isn't there")
        for file in request.removed_files:
            remove_host(request.address, self.file_index, self.dummy_peer_size, file)
        return napster_pb2.ServerResponse(success=True, message="Files updated successfully")

    def DeregisterPeer(self, request, context):
        """
        Deregister the peer from the server
        :param request: Request object containing the peer address
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        remove_host(request.address, self.file_index, self.dummy_peer_size)
        return napster_pb2.ServerResponse(success=True, message="Deregistered successfully")


def serve(broker_address):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    napster_pb2_grpc.add_NapsterServerServicer_to_server(NapsterServerServicer(broker_address), server)
    server.add_insecure_port(broker_address)
    print(f"Napster server is running on {broker_address}")
    server.start()
    server.wait_for_termination()

def register_with_load_balancer(broker_address):
    # Assuming the load balancer has a fixed address (update this to your load balancer's address)
    load_balancer_address = "localhost:50052" 
    try:
        channel = grpc.insecure_channel(load_balancer_address)
        stub = napster_pb2_grpc.LoadBalancerStub(channel)
        response = stub.RegisterBroker(napster_pb2.BrokerInfo(address=broker_address, status=napster_pb2.StatusType.SUCCESS))
        print("Registered with load balancer:", response.message)
        serve(broker_address)
    except Exception as e:
        print("Failed to register with load balancer:", e)


if __name__ == "__main__":
    broker_address = f"{get_local_ip()}:{get_free_port()}"
    register_with_load_balancer(broker_address)
