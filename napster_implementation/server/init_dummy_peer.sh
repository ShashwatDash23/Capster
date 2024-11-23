#!/bin/bash

# This script initializes a dummy peer with a random port number and a server IP

# Throw error if the number of arguments is not 2
if [ "$#" -ne 2 ]; then
    echo "Usage: ./init_dummy_peer.sh <server_ip> <port>"
    exit 1
fi

# Get the server IP
server_ip=$1

# Get the port
port=$2

# Create a dummy peer
echo "[init_dummy_peer.sh] Creating a dummy peer with port number $port"
cd ../dummy_peer
python3 dummy_peer.py -s $server_ip -p $port &
echo "[init_dummy_peer.sh] Dummy peer created successfully"
cd -
