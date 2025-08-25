from datetime import date, datetime
import meshtastic
import meshtastic.serial_interface
import meshtastic.tcp_interface
from pubsub import pub
import time
import asyncio
import websockets
import json
from typing import Set


robot_node_id = ''
active_channel = 5 # 機器人所在的頻道
prefix_word_to_call_robot='@ab' # 呼叫機器人的前綴
robot_reply_text = "[台中@西屯東海@LORA_ONLY] 已抄收" # 機器人回覆的文字

# 存儲所有連接的 WebSocket clients
connected_clients: Set[websockets.WebSocketServerProtocol] = set()
node_position_report_store = {
    'test_node':[date.today()]
}
# 新增: 廣播訊息給所有連接的 WebSocket clients
async def broadcast_to_websocket(message: dict):
    if not connected_clients:  # 如果沒有連接的客戶端，直接返回
        return
    
    # 將訊息轉換為 JSON 字串 須注意編碼問題
    message_str = json.dumps(message, ensure_ascii=True)
    
    # 廣播訊息給所有連接的客戶端
    disconnected_clients = set()
    for client in connected_clients:
        try:
            await client.send(message_str)
        except websockets.exceptions.ConnectionClosed:
            disconnected_clients.add(client)
    
    # 移除已斷開連接的客戶端
    for client in disconnected_clients:
        connected_clients.remove(client)

def log_with_websocket(message: str):
    print(f"{message}")
    asyncio.run(broadcast_to_websocket({"type": "log", "message": message}))

# 新增: WebSocket 連接處理
async def handle_websocket(websocket):
    # 新的客戶端連接
    print(f"New WebSocket client connected from {websocket.remote_address}")
    connected_clients.add(websocket)
    
    try:
        # 保持連接直到客戶端斷開
        await websocket.wait_closed()
    finally:
        # 客戶端斷開連接時移除
        connected_clients.remove(websocket)
        print(f"WebSocket client disconnected from {websocket.remote_address}")



# isUserCallRobot: 判斷文字訊息是否以 @tab 開頭，作為呼叫機器人的指令
def isUserCallRobot(text: str):
    return text.startswith(prefix_word_to_call_robot)


# getShortName: 取得 from_id 的最後4個字元，作為簡短識別
def getShortName(from_id: str):
    #抓取最後4個字元
    return from_id[-4:]


# getPacketInfo: 取得訊號資訊，包含 SNR 和 RSSI
def getPacketInfo(packet):
    snr = packet.get('rxSnr', 'unknown')
    rssi = packet.get('rxRssi', 'unknown')
    isViaMqtt = packet.get('viaMqtt', False)
    isViaMqttStr = "YES" if isViaMqtt else "NO"
    hopLimit = packet.get('hopLimit', 'unknown')
    hopStart = packet.get('hopStart', 'unknown')
    hopNum = hopLimit - hopStart
    text = packet.get('decoded').get('text', 'unknown')
    return snr, rssi, isViaMqttStr, hopNum, hopLimit, text

# handle_user_call_robot: 處理使用者呼叫機器人的函數
def handle_user_call_robot(packet, from_id, interface, active_channel):
                    snr, rssi, isViaMqttStr, hopNum, hopLimit, text = getPacketInfo(packet)
                    if isViaMqttStr == "YES":
                        log_with_websocket(f"Receive user call robot via MQTT, skip reply")
                        return

                    textWithoutPrefix = text.replace(prefix_word_to_call_robot, '')
                    shortName = getShortName(from_id)
                    # 組合文字訊息
                    reply_text = f"{robot_reply_text}-[{shortName}]:{textWithoutPrefix}\nS/R: {snr}/{rssi}\nMQTT?: {isViaMqttStr}\nHop: {hopNum}/{hopLimit}"
                    log_with_websocket(f"Send reply text: {reply_text}")
                    # 發送文字到指定頻道
                    interface.sendText(
                        text=reply_text,
                        channelIndex=active_channel,
                        wantAck=True  # 要求對方確認收到
                    )

# onReceive: 接收訊息的處理函數
def onReceive(packet, interface): # you can use this to receive messages
    # 直接存取基本欄位
    from_id = packet.get('fromId', 'unknown')
    to_id = packet.get('toId', 'unknown')
    msg_id = packet.get('id')
    
    # 取得解碼後的資料
    decoded = packet.get('decoded', {})
    port_num = decoded.get('portnum')
    payload = decoded.get('payload')
    channel = packet.get('channel')

    log_with_websocket(f"[{port_num}] from: {from_id} to: {to_id}")
    
    # 根據不同的 portnum 處理不同類型的訊息
    if port_num == 'TELEMETRY_APP':
        # 如果是遙測資料，decoded 中應該有 telemetry 欄位
        telemetry = decoded.get('telemetry', {})
        # 處理遙測資料...
        #print(f"Telemetry data: {telemetry}")

    elif port_num == 'POSITION_APP':
        position = decoded.get('position', {})
        #取得當前時間
        current_time = datetime.now()
        if node_position_report_store.get(from_id) is None: 
            node_position_report_store[from_id] = [current_time]
        else:
            node_position_report_store[from_id].append(current_time)

        #比較當前時間與前次時間的差值
        if len(node_position_report_store[from_id]) > 1:
            last_time = node_position_report_store[from_id][-2]
            time_diff = current_time - last_time
            log_with_websocket(f"Time difference: {time_diff} seconds")

        log_with_websocket(f"Receive position data: {position}")
        log_with_websocket(f"node_position_report_store: {node_position_report_store}")
    
    elif port_num == 'TEXT_MESSAGE_APP':
        # 如果是文字訊息，payload 會是文字內容
        try:
            text = payload.decode('utf-8')
            #log_with_websocket(f"Receive text message: {text}")

            # 如果訊息是使用者呼叫機器人，且頻道相同，且不是機器人自己發的
            if isUserCallRobot(text) and channel == active_channel and from_id != robot_node_id:
                #log_with_websocket(f"Receive user call robot: {text}")
                handle_user_call_robot(packet, from_id, interface, active_channel)

        except:
            log_with_websocket(f"Can't decode text message: {payload}")
    else:
        log_with_websocket(f"Other type message, original payload: {payload}")

# send_text_to_channel: 發送文字訊息到指定頻道
def send_text_to_channel(interface, text: str, channel: int = 0):
    """
    發送文字訊息到指定頻道
    
    Args:
        interface: Meshtastic serial interface
        text: 要發送的文字
        channel: 目標頻道號碼（預設為 0）
    """
    try:
        # 發送文字到指定頻道
        interface.sendText(
            text=text,
            channelIndex=channel,
            wantAck=True  # 要求對方確認收到
        )
        print(f"訊息 '{text}' 已發送到頻道 {channel}")
    except Exception as e:
        print(f"發送失敗: {str(e)}")

# 修改: main 函數，加入 WebSocket server
async def run_websocket_server_async():
    # 啟動 WebSocket server
    ws_server = await websockets.serve(handle_websocket, "localhost", 8765)
    print("WebSocket server started on ws://localhost:8765")
    
    # 保持 WebSocket server 運行
    await ws_server.wait_closed()

# create_interface: 建立通訊介面
# mode: serial 或 tcp
def create_interface(mode: str):
    if mode == "serial":
        return meshtastic.serial_interface.SerialInterface()
    elif mode == "tcp":
        return meshtastic.tcp_interface.TCPInterface(hostname='meshtastic.local')
    else:
        raise ValueError(f"Invalid mode: {mode}")

# main: 主函數
def main():
    # 連接到 Meshtastic 裝置
    interface = create_interface("tcp")
    # 註冊接收訊息的處理函數
    pub.subscribe(onReceive, "meshtastic.receive")
    # 啟動 WebSocket server
    print("Starting WebSocket server...")
    asyncio.run(run_websocket_server_async())

    while True:
        time.sleep(1)

    # send_text_to_channel(interface, "TEST", channel=2)

if __name__ == "__main__":

    import sys

    # 預設參數
    active_channel = 2
    user_call_prefix = "ab"
    robot_reply_text = "[台中@西屯東海@LORA_ONLY] 已抄收"

    print(sys.argv)
    # 解析命令列參數
    if len(sys.argv) > 1:
        try:
            active_channel = int(sys.argv[1])
        except ValueError:
            print(f"activeChannel 參數需為整數，已使用預設值 {active_channel}")

    # 解析使用者呼叫機器人的前綴設定值
    if len(sys.argv) > 2:
            user_call_prefix = sys.argv[2]

    # 解析機器人回覆的文字設定值
    if len(sys.argv) > 3:
        robot_reply_text = sys.argv[3]

    # 更新全域變數
    active_channel = active_channel
    prefix_word_to_call_robot = '@' + user_call_prefix
    robot_reply_text = robot_reply_text

    print(f"@active_channel: {active_channel}")
    print(f"@prefix_word_to_call_robot: {prefix_word_to_call_robot}")
    print(f"@robot_reply_text: {robot_reply_text}")

    main()