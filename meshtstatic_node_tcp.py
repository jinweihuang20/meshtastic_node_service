import socket
import struct
from meshtastic.protobuf import mesh_pb2

def pack_message(msg_bytes: bytes) -> bytes:
    # TCP header: 0x94C3 + protobuf長度(2 bytes big endian)
    return b'\x94\xC3' + struct.pack('>H', len(msg_bytes)) + msg_bytes

def recv_message(sock):
    header = sock.recv(4)
    if len(header) < 4 or header[0] != 0x94 or header[1] != 0xC3:
        return None
    length = struct.unpack('>H', header[2:4])[0]
    data = b''
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            break
        data += chunk
    if len(data) != length:
        return None
    return data

def main():
    MESHTASTIC_IP = "172.20.10.3"  # 請換成你的裝置 IP
    MESHTASTIC_PORT = 4403

    to_radio = mesh_pb2.ToRadio()
    to_radio.want_config_id = 4  
    
    # want_config_id 設定值 :
    # 0	ALL	請求所有設定
    # 1	RADIO	無線電相關設定
    # 2	NETWORK	網路設定
    # 3	DISPLAY	顯示器設定
    # 4	POWER	電源管理設定
    # 5	POSITION	定位相關設定
    # 6	SENSOR	感測器相關設定
    # 7	USER	使用者相關設定
    # 8	GPS	GPS 模組相關設定

    packet = pack_message(to_radio.SerializeToString())

    with socket.create_connection((MESHTASTIC_IP, MESHTASTIC_PORT)) as sock:
        print(f"Connected to {MESHTASTIC_IP}:{MESHTASTIC_PORT}")
        sock.sendall(packet)
        print("Sent want_config_id = 0 request")

        while True:
            resp = recv_message(sock)
            if resp is None:
                print("No more data or connection closed.")
                break
            from_radio = mesh_pb2.FromRadio()
            from_radio.ParseFromString(resp)
            print("Received FromRadio message:")
            print(from_radio)
            print('---')

if __name__ == "__main__":
    main()
