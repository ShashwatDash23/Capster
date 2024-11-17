import grpc
from concurrent import futures
import os, sys
from collections import defaultdict
import random
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
from server_utils import remove_host
import napster_pb2, napster_pb2_grpc

class NapsterServerServicer(napster_pb2_grpc.NapsterServerServicer):
    def __init__(self):
        self.file_index = defaultdict(list)  # Maps file name to peer address

    def RegisterPeer(self, request, context):
        for file in request.files:
            self.file_index[file] += [request.address]
            print("Received file:", file, "from peer:", request.address)
        return napster_pb2.ServerResponse(success=True, message="Registered successfully")

    def GetFileOwner(self, request, context):
        if request.file_name in self.file_index:
            peer_idx = random.randint(0, len(self.file_index[request.file_name]) - 1)
            peer_address = self.file_index[request.file_name][peer_idx]
            print("Sending file: ", request.file_name, "to peer: ", request.peer_address)
            return napster_pb2.FileResponse(peer_address=peer_address, message="File found")
        return napster_pb2.FileResponse(peer_address="", message="File not found")

    def UpdateFiles(self, request, context):
        for file in request.added_files:
            self.file_index[file] += [request.address]
            print("Received file:", file, "from peer:", request.address)
        for file in request.removed_files:
            remove_host(request.address, self.file_index, file)
        return napster_pb2.ServerResponse(success=True, message="Files updated successfully")

    def DeregisterPeer(self, request, context):
        remove_host(request.address, self.file_index)
        return napster_pb2.ServerResponse(success=True, message="Deregistered successfully")


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    napster_pb2_grpc.add_NapsterServerServicer_to_server(NapsterServerServicer(), server)
    server.add_insecure_port("[::]:50051")
    print("Napster server is running on port 50051")
    server.start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
