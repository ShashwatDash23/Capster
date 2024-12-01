import grpc
from concurrent import futures
import os, sys
from collections import defaultdict
import threading
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from server_utils import *
import napster_pb2, napster_pb2_grpc
from pprint import pprint

class NapsterServerServicer(napster_pb2_grpc.NapsterServerServicer):
    def __init__(self, address="localhost:50051"):
        self.file_index = defaultdict(lambda: defaultdict(list))  # Maps file name to host peer IP:Port address(es) which are mapped to the peers that have the file
        self.dummy_peer_size = defaultdict(int) # Maps dummy peer IP:Port address to the number of files it has
        self.address = address
        self.dummy_peer_capacity = 10
        self.min_free_dummies = 1
        self.broker_list = [] # List of registered brokers
        self.flip_flag = False

        print("The broker address is: ", self.address)
        # Start the dummy peer servers
        for _i in range(2):
            try:
                add_new_dummy_peer(self.dummy_peer_size)
            except Exception as e:
                print(f"Error starting dummy peer server: {e}")

        self.hasChanged = False
        self.syncing_thread = threading.Thread(target=self.syncChanges, daemon=True)
        self.syncing_thread.start()

    def Ping(self, request, context):
        """
        Dummy ping function to check if the server is up
        :param request: Request object
        :param context: Context object
        :return: Status message indicating the success of the operation
        """
        return napster_pb2.Status(message=napster_pb2.StatusType.SUCCESS)

    def RegisterPeer(self, request, context):
        """
        Register the peer with the server
        :param request: Request object containing the peer address and files it has
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        for file_name in self.file_index:
            if request.address in self.file_index[file_name]: # the entry exists, check if peer is in entry
                if request.address not in self.file_index[file_name][request.address]: # this is for when recovering from a peer crash
                    self.file_index[file_name][request.address] += [request.address]
                else: # won't happen since we'd have deleted the peer from the entry, but just in case
                    print("File already exists")
                    return napster_pb2.ServerResponse(success=False, message="File already exists")
        
        # Files not present, so add them
        for file in request.files:
            if request.address not in self.file_index[file]: # this is for when NOT recovering from a peer crash or when the file is new
                self.file_index[file][request.address] += [request.address]
                print("Received file:", file, "from peer:", request.address)
                duplicate_at_dummy_peer(self.dummy_peer_size, file, request.address, self.dummy_peer_capacity, self.file_index, self.min_free_dummies)
                print("Dummy peer size: ", self.dummy_peer_size)
        # pprint(self.file_index)
        self.broadcastChangesToBrokers()
        return napster_pb2.ServerResponse(success=True, message="Registered successfully")
    
    def UpdateBrokerList(self, request, context):
        """
        Update the list of brokers
        :param request: Request object containing the broker addresses
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        try:
            self.broker_list = request.addresses
            print("Updated broker list:", self.broker_list)
            return napster_pb2.ServerResponse(success=True, message="Broker list updated successfully")
        except Exception as e:
            print("Failed to update broker list:", e)
            return napster_pb2.ServerResponse(success=False, message="Failed to update broker list")
        
    def SyncBroker(self, request, context):
        """
        Sync changes received from another broker
        :param request: Request object containing the file index of the other broker
        :param context: Context object
        :return: 
        """
        try:
            merged_index = defaultdict(lambda: defaultdict(list))
            new_file_index = proto_to_file_index(request)
            new_dummy_peer_size = proto_to_dummy_peer_size(request)

            all_files = set(self.file_index.keys()).union(set(new_file_index.keys()))

            for file in all_files:
                # Get the peer addresses for the file from both brokers
                peers1 = self.file_index.get(file, {})
                peers2 = new_file_index.get(file, {})
                all_peers = set(peers1.keys()).union(set(peers2.keys()))
                                                    
                for peer in all_peers:
                    addresses1 = set(peers1.get(peer, []))
                    addresses2 = peers2.get(peer, [])
                    merged_index[file][peer] = list(set(addresses1).union(set(addresses2)))

            self.file_index = merged_index

            # Merge the dummy peer sizes
            for peer in new_dummy_peer_size:
                if peer in self.dummy_peer_size:
                    self.dummy_peer_size[peer] = max(self.dummy_peer_size[peer], new_dummy_peer_size[peer])
                else:
                    self.dummy_peer_size[peer] = new_dummy_peer_size[peer]

            print("Synced changes with another broker")
            pprint(self.file_index)
            # pprint(self.dummy_peer_size)
            return napster_pb2.ServerResponse(success=True, message="Changes synced successfully")
        except Exception as e:
            print("Failed to sync changes with another broker:", e)
            return napster_pb2.ServerResponse(success=False, message="Failed to sync changes with another broker")

        
    def broadcastChangesToBrokers(self):
        """
        Broadcast changes to the list of brokers
        :return: None
        """
        for broker_address in self.broker_list:
            if broker_address == self.address:
                continue
            try:
                channel = grpc.insecure_channel(broker_address)
                stub = napster_pb2_grpc.NapsterServerStub(channel)
                file_index_proto = file_index_to_proto(self.file_index)
                print(type(file_index_proto))
                pprint(file_index_proto)
                stub.SyncBroker(napster_pb2.SyncRequest(file_index=file_index_proto, dummy_peers_index=self.dummy_peer_size))
            except Exception as e:
                print(f"Error broadcasting changes to broker {broker_address}: {e}")

    def broadcastDelete(self, file_name, peer_address):
        """
        Broadcast deletes to the list of brokers
        :param file_name: Name of the file to delete
        :param peer_address: Address of the peer to delete
        :return: None
        """
        for broker_address in self.broker_list:
            if broker_address == self.address:
                continue
            try:
                channel = grpc.insecure_channel(broker_address)
                stub = napster_pb2_grpc.NapsterServerStub(channel)
                stub.SyncDelete(napster_pb2.FileRequest(file_name=file_name, peer_address=peer_address))
            except Exception as e:
                print(f"Error broadcasting delete to broker {broker_address}: {e}")
    
    def SyncDelete(self, request, context):
        """
        Delete a file to sync with another broker
        :param request: Request object containing the file name
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        try:
            if request.file_name in self.file_index and request.peer_address in self.file_index[request.file_name]:
                del self.file_index[request.file_name][request.peer_address]
                if len(self.file_index[request.file_name]) == 0:
                    del self.file_index[request.file_name]
                print(f"Deleted file {request.file_name} by {request.peer_address}")
                print(f"File index after delete: {self.file_index}")
                return napster_pb2.ServerResponse(success=True, message="File deleted successfully")
            return napster_pb2.ServerResponse(success=False, message="File not found")
        except Exception as e:
            print(f"Failed to delete file {request.file_name} by {request.peer_address}:", e)
            return napster_pb2.ServerResponse(success=False, message="Failed to delete file")

    def RemovePeerFromFiles(self, request, context):
        """
        Remove the peer from the file index
        :param request: Request object containing the peer address
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        # Iterate through the file_index and if it appears in the list of addresses for any file, remove it
        try:
            if request.remove_host: # removes the peer and its files completely
                remove_host(request.address, self.file_index, self.dummy_peer_size, remote_host=True)
            else: # removes the peer from all the entries but doesn't delete the entries
                for file in self.file_index:
                    for peer in self.file_index[file].keys():
                        if request.address in self.file_index[file][peer]:
                            self.file_index[file][peer].remove(request.address)
                            print(f"Removed peer {request.address} from file {file}")
            return napster_pb2.ServerResponse(success=True, message="Peer removed successfully")
        except Exception as e:
            print(f"Failed to remove peer {request.address} from files:", e)
            return napster_pb2.ServerResponse(success=False, message="Failed to remove peer from files")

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
            peer_addresses = peer_addresses[::-1] if self.flip_flag else peer_addresses
            self.flip_flag = not self.flip_flag
            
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
                if request.address in self.file_index[file] and request.address in self.file_index[file][request.address]:
                    print(f"File '{file}' already exists in the server")
                    return napster_pb2.ServerResponse(success=False, message=f"File '{file}' already exists in the server")

            for file in request.added_files:
                self.file_index[file][request.address] += [request.address]
                duplicate_at_dummy_peer(self.dummy_peer_size, file, request.address, self.dummy_peer_capacity, self.file_index, self.min_free_dummies)
                print("Received file:", file, "from peer:", request.address)
                print("Dummy peer size: ", self.dummy_peer_size)
                self.hasChanged = True
            # self.broadcastChangesToBrokers()
            return napster_pb2.ServerResponse(success=True, message=f"Files: {request.added_files} have been added successfully.")
    
        # Check if any of the files to be removed are not present 
        for file in request.removed_files:
            if file not in self.file_index:
                print(f"Could not remove file '{file}' because it isn't there")
                return napster_pb2.ServerResponse(success=False, message=f"Could not remove file '{file}' because it isn't there")
        for file in request.removed_files:
            remove_host(request.address, self.file_index, self.dummy_peer_size, remote_host=False, file_name=file)
            self.broadcastDelete(file, request.address)
        return napster_pb2.ServerResponse(success=True, message="Files updated successfully")
    
    def syncChanges(self):
        """
        Periodically sync changes with other brokers
        """
        while True:
            if self.hasChanged:
                self.broadcastChangesToBrokers()
                self.hasChanged = False
            time.sleep(10)

    def DeregisterPeer(self, request, context):
        """
        Deregister the peer from the server
        :param request: Request object containing the peer address
        :param context: Context object
        :return: ServerResponse object containing the success status and message
        """
        remove_host(request.address, self.file_index, self.dummy_peer_size, remote_host=False)
        # self.broadcastChangesToBrokers()
        return napster_pb2.ServerResponse(success=True, message="Deregistered successfully")


def serve(broker_address):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    napster_pb2_grpc.add_NapsterServerServicer_to_server(NapsterServerServicer(broker_address), server)
    server.add_insecure_port(broker_address)
    print(f"Napster server is running on {broker_address}")
    server.start()
    register_with_load_balancer(broker_address)
    server.wait_for_termination()

def register_with_load_balancer(broker_address):
    # Assuming the load balancer has a fixed address (update this to your load balancer's address)
    # TODO: argparse this
    load_balancer_address = sys.argv[1] if len(sys.argv) > 1 else "localhost:50051"
    try:
        channel = grpc.insecure_channel(load_balancer_address)
        stub = napster_pb2_grpc.LoadBalancerStub(channel)
        response = stub.RegisterBroker(napster_pb2.BrokerInfo(addresses=[broker_address], status=napster_pb2.StatusType.SUCCESS))
        print("Registered with load balancer:", response.message)
    except Exception as e:
        print("Failed to register with load balancer:", e)


if __name__ == "__main__":
    broker_address = f"{get_local_ip()}:{get_free_port()}"
    serve(broker_address)
