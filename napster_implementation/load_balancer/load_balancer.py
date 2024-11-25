import grpc
from concurrent import futures
import sys, os
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
import napster_pb2
import napster_pb2_grpc

class LoadBalancerServicer(napster_pb2_grpc.LoadBalancerServicer):
    def __init__(self):
        self.brokers = []  # List of registered brokers
        self.current_index = 0  # Index to track round-robin assignment

    def RegisterBroker(self, request, context):
        """
        Register a new broker with the load balancer.
        """
        if request.address not in self.brokers:
            self.brokers.append(request.address)
            print(f"Broker {request.address} registered.")
            return napster_pb2.ServerResponse(success=True, message="Broker registered successfully.")
        else:
            return napster_pb2.ServerResponse(success=False, message="Broker already registered.")

    def GetBrokerForRequest(self, request, context):
        """
        Assign a broker to the peer using round-robin.
        """
        if not self.brokers:
            return napster_pb2.ServerResponse(success=False, message="No brokers available.")

        # Assign the next broker in round-robin order
        broker = self.brokers[self.current_index]
        self.current_index = (self.current_index + 1) % len(self.brokers)
        print(f"Assigned broker {broker}")
        return napster_pb2.BrokerInfo(address=broker, status=napster_pb2.StatusType.SUCCESS)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    napster_pb2_grpc.add_LoadBalancerServicer_to_server(LoadBalancerServicer(), server)
    server.add_insecure_port("[::]:50052")
    print("Load Balancer is running on port 50052")
    server.start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
