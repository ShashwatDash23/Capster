def remove_host(peer_address, file_index, file_name = None):
    deleted_any = False
    for file, peer_addresses in list(file_index.items()):
        if (not file_name or file == file_name) and peer_address in peer_addresses:
            if len(peer_addresses) == 1:
                del file_index[file]
            else:
                peer_addresses.remove(peer_address)
            deleted_any = True
            print("Deleted file:", file, "from peer:", peer_address)
            if file_name: 
                return True # purely an optimizationw
    return deleted_any