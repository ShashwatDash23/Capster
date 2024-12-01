import grpc
from concurrent import futures
import sys, os
import time
import threading
sys.path.append(os.path.join(os.path.dirname(__file__), "../protos/"))
import napster_pb2
import napster_pb2_grpc
import subprocess
import socket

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

class LoadBalancerServicer(napster_pb2_grpc.LoadBalancerServicer):
    def __init__(self):
        self.brokers = []  # List of registered brokers
        self.current_index = 0  # Index to track round-robin assignment
        self.broker_failures = {}  # Dictionary to track broker failures
        self.failure_threshold = 3  # Number of failures before removing a broker
        self.peer_removal_threshold = 10  # Number of failures before removing a peer
        self.heartbeat_thread_broker = threading.Thread(target=self.monitorBrokerHeartbeat, daemon=True)
        self.heartbeat_thread_broker.start()
        self.peer_failures = {}  # Dictionary to track peer failures
        self.heartbeat_thread_peer = threading.Thread(target=self.monitorPeerHeartbeat, daemon=True)
        self.heartbeat_thread_peer.start()

    def createNewBroker(self):
        """
        Create a new broker.
        """
        start_time = time.time()
        subprocess.run(["bash", "init_test_broker.sh"])
        address = f"{get_local_ip()}:50065"
        channel = grpc.insecure_channel(address)
        stub = napster_pb2_grpc.NapsterServerStub(channel)
        while True:
            try:
                status = stub.Ping(napster_pb2.Empty())
                print("status: ", status.message)
                if status.message == napster_pb2.StatusType.SUCCESS:
                    print(f"The new broker has finally started at {address}")
                    print(f"Time taken to start the broker: {time.time() - start_time} seconds")
                    break
            except Exception as e:
                # print(f"Error starting dummy peer server: {e}")
                time.sleep(0.5)
        

    def RegisterBroker(self, request, context):
        """
        Register a new broker with the load balancer.
        """
        if request.address not in self.brokers:
            self.brokers.append(request.address)
            self.broker_failures[request.address] = 0
            print(f"Broker {request.address} registered.")
            self.broadcastBrokerList()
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
        broker = self.brokers[self.current_index % len(self.brokers)]
        self.current_index = (self.current_index + 1) % len(self.brokers)
        print(f"Assigned broker {broker}")
        if request.address not in self.peer_failures:
            self.peer_failures[request.address] = 0
        return napster_pb2.BrokerInfo(address=broker, status=napster_pb2.StatusType.SUCCESS)
    
    def broadcastBrokerList(self):
        """
        Broadcast the list of brokers to all registered brokers.
        """
        for broker_address in self.brokers:
            channel = grpc.insecure_channel(broker_address)
            stub = napster_pb2_grpc.NapsterServerStub(channel)
            stub.UpdateBrokerList(napster_pb2.BrokerList(addresses=self.brokers))
        print("Broker list broadcasted to all brokers.")

    def removePeerFromBrokers(self, peer_address, remove_host=False):
        """
        Remove the peer ips from file_index from all brokers.
        """
        for broker_address in self.brokers:
            try:
                channel = grpc.insecure_channel(broker_address)
                stub = napster_pb2_grpc.NapsterServerStub(channel)
                stub.RemovePeerFromFiles(napster_pb2.RemovePeer(address=peer_address, remove_host=remove_host))
            except Exception as e:
                print(f"Error removing peer {peer_address} from broker {broker_address}: {e}")
        # print(f"Peer {peer_address} removed from all brokers.")

    def monitorBrokerHeartbeat(self):
        """
        Periodically check the health of the brokers.
        """
        while True:
            broker_addresses = list(self.broker_failures.keys())
            for broker_address in broker_addresses:
                channel = grpc.insecure_channel(broker_address)
                stub = napster_pb2_grpc.NapsterServerStub(channel)
                try:
                    response = stub.Ping(napster_pb2.Empty())
                    if response.message != napster_pb2.StatusType.SUCCESS:
                        self.broker_failures[broker_address] += 1
                        print(f"Broker {broker_address} failed. Failures: {self.broker_failures[broker_address]}")
                        if self.broker_failures[broker_address] >= self.failure_threshold:
                            self.brokers.remove(broker_address)
                            self.broker_failures.pop(broker_address)
                            print(f"Broker {broker_address} removed.")
                            self.broadcastBrokerList()
                            self.createNewBroker()
                    if response.message == napster_pb2.StatusType.SUCCESS:
                        print(f"Broker {broker_address} is healthy.")
                        self.broker_failures[broker_address] = 0
                except Exception as e:
                    self.broker_failures[broker_address] += 1
                    print(f"Broker {broker_address} failed. Failures: {self.broker_failures[broker_address]}")
                    # print(f"Error: {e}")
                    if self.broker_failures[broker_address] >= self.failure_threshold:
                        self.brokers.remove(broker_address)
                        self.broker_failures.pop(broker_address)
                        print(f"Broker {broker_address} removed.")
                        self.broadcastBrokerList()
                        self.createNewBroker()
            time.sleep(2)

    def monitorPeerHeartbeat(self):
        """
        Periodically check the health of the peers.
        """
        while True:
            addresses = list(self.peer_failures.keys())
            for peer_address in addresses:
                # print(f"Checking peer {peer_address}")
                channel = grpc.insecure_channel(peer_address)
                stub = napster_pb2_grpc.PeerStub(channel)
                try:
                    response = stub.Ping(napster_pb2.Empty())
                    if response.message != napster_pb2.StatusType.SUCCESS:
                        self.peer_failures[peer_address] += 1
                        print(f"Peer {peer_address} failed. Failures: {self.peer_failures[peer_address]}")

                        if self.peer_failures[peer_address] >= self.peer_removal_threshold:
                            self.peer_failures.pop(peer_address)
                            print(f"Peer {peer_address} removed.")
                            self.removePeerFromBrokers(peer_address, remove_host=True)
                            continue

                        if self.peer_failures[peer_address] == self.failure_threshold:
                            # self.peer_failures.pop(peer_address)
                            # print(f"Peer {peer_address} removed.")
                            print(f"Removing peer {peer_address} from all brokers.")
                            self.removePeerFromBrokers(peer_address)

                    if response.message == napster_pb2.StatusType.SUCCESS:
                        print(f"Peer {peer_address} is healthy.")
                        self.peer_failures[peer_address] = 0
                except Exception as e:
                    self.peer_failures[peer_address] += 1
                    print(f"Peer {peer_address} failed. Failures: {self.peer_failures[peer_address]}")
                    if self.peer_failures[peer_address] >= self.peer_removal_threshold:
                        self.peer_failures.pop(peer_address)
                        print(f"Peer {peer_address} removed.")
                        self.removePeerFromBrokers(peer_address, remove_host=True)
                        continue

                    if self.peer_failures[peer_address] == self.failure_threshold:
                        # self.peer_failures.pop(peer_address)
                        # print(f"Peer {peer_address} removed.")
                        print(f"Removing peer {peer_address} from all brokers.")
                        self.removePeerFromBrokers(peer_address)
            time.sleep(2)



def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    napster_pb2_grpc.add_LoadBalancerServicer_to_server(LoadBalancerServicer(), server)
    server.add_insecure_port("[::]:50052")
    print("Load Balancer is running on port 50052")
    server.start()
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
