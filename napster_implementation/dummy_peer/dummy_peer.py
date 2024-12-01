import grpc
from concurrent import futures
import threading
import os, sys
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from dummy_peer_utils import parse_peer_arguments
import napster_pb2, napster_pb2_grpc

class DummyPeer(napster_pb2_grpc.DummyPeerServicer):
    def __init__(self, server_address, peer_address):
        self.server_address = server_address
        self.peer_address = peer_address
        self.files = []
        self.lock = threading.Lock()
        self.downloads_folder = f"downloads_{peer_address}"
        if not os.path.exists(self.downloads_folder):
            os.makedirs(self.downloads_folder)

    def Ping(self, request, context):
        """
        Dummy ping function to check if the server is up
        :param request: Request object
        :param context: Context object
        :return: Status message indicating the success of the operation
        """
        return napster_pb2.Status(message=napster_pb2.StatusType.SUCCESS)

    # Peer gRPC Servicer Implementation
    def GetFile(self, request, context):
        """
        Send the requested file to the peer
        :param request: Request object containing the file name and peer address
        :param context: Context object
        :return: FileDataChunk object containing the file content
        """
        if request.file_name in self.files:
            print(f"[dummy {self.peer_address}] Sending file:", request.file_name, "to peer:", request.peer_address)
            with open(os.path.join(self.downloads_folder, request.file_name), "rb") as f:
                while True:
                    content_chunk = f.read(1024)
                    if not content_chunk:
                        break
                    yield napster_pb2.FileDataChunk(content=content_chunk)
            return
        context.abort(grpc.StatusCode.NOT_FOUND, "File not found")

    def DuplicatePeerFile(self, request, context):
        """
        Duplicate the file present in another peer
        :param request: Request object containing the file name and the peer address of the file owner
        :param context: Context object
        :return: Status message indicating the success of the operation
        """
        print(f"[dummy {self.peer_address}] Received request from:", request.peer_address)
        with self.lock:
            channel = grpc.insecure_channel(request.peer_address)
            stub = napster_pb2_grpc.PeerStub(channel)
            try:
                print(f"[dummy {self.peer_address}] Saving to folder '{self.downloads_folder}' file:", request.file_name)
                with open(os.path.join(self.downloads_folder, request.file_name), "wb") as f:
                    print(f"[dummy {self.peer_address}] Duplicating file '{request.file_name}'...")
                    for chunk in stub.GetFile(napster_pb2.FileRequest(file_name=request.file_name, peer_address=self.peer_address)):
                        f.write(chunk.content)
                self.files.append(request.file_name)
                print(f"[dummy {self.peer_address}] File {request.file_name} duplicated from peer {request.peer_address}")
                return napster_pb2.DummyPeerStatus(message=napster_pb2.StatusType.SUCCESS, file_count=len(self.files))
            except grpc.RpcError as e:
                print(f"[dummy {self.peer_address}] Error duplicating file {request.file_name} from peer {request.peer_address}: {e.details()}")
                return napster_pb2.DummyPeerStatus(message=napster_pb2.StatusType.ERROR, file_count=len(self.files))
        
    def DeleteFile(self, request, context):
        """
        Delete its copy of the file which it got from another peer
        :param request: Request object containing the file name
        :param context: Context object
        :return: Status message indicating the success of the operation
        """    
        with self.lock:    
            try:
                os.remove(os.path.join(self.downloads_folder, request.file_name))
                self.files.remove(request.file_name)
                print(f"[dummy {self.peer_address}] File {request.file_name} deleted")
                return napster_pb2.DummyPeerStatus(message=napster_pb2.StatusType.SUCCESS, file_count=len(self.files))
            except FileNotFoundError:
                print(f"[dummy {self.peer_address}] File {request.file_name} not found")
                return napster_pb2.DummyPeerStatus(message=napster_pb2.StatusType.ERROR, file_count=len(self.files))
        
    # Start the dummy peer server
    def serve(self):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        napster_pb2_grpc.add_DummyPeerServicer_to_server(self, server)
        server.add_insecure_port(self.peer_address)
        server.start()
        server.wait_for_termination()

if __name__ == "__main__":
    
    try:
        server_address, peer_address = parse_peer_arguments(sys.argv)
        print(f"[dummy] Server address: {server_address}")
        print(f"[dummy] Peer address: {peer_address}")
        print()
    except ValueError as e:
        print(e)
        sys.exit(1)

    dummyPeer = DummyPeer(server_address, peer_address)
    dummyPeer.serve()
    