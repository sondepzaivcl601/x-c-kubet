# xocdia.py
import asyncio
import json
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from collections import deque
from flask import Flask, jsonify
from flask_cors import CORS
import websockets

# ================== CẤU HÌNH ==================
WS_URL = (
    "wss://xocdialivestream.qjwqwjhdasjb2ju78.com/signalr/connect.."
)

FLASK_PORT = 4199
MAX_HISTORY = 30
PING_INTERVAL = 5

# SignalR gửi kèm record separator \x1e ở cuối mỗi message
RS = "\x1e"

# Message khởi tạo SignalR
INIT_MESSAGES = [
    '{"M":"EnterLobby","A":[1,1],"H":"sedieLiveHub","I":0}',
    '{"M":"PingPong","H":"sedieLiveHub","I":1}',
    '{"M":"PlayNow","H":"sedieLiveHub","I":2}',
]

PING_MESSAGE = '{"M":"PingPong","H":"sedieLiveHub","I":9}'

WS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/155.0.0.0 Safari/537.36",
    "Origin": "https://xocdialivestream.qjwqwjhdasjb2ju78.com",
    "Pragma": "no-cache",
    "Cache-Control": "no-cache",
    "Accept-Language": "vi-VN,vi;q=0.9,fr-FR;q=0.8,fr;q=0.7,en-US;q=0.6,en;q=0.5",
}

# ================== FLASK APP ==================
app = Flask(__name__)
CORS(app)

# ----- State Xóc Đĩa -----
latest_xocdia = {
    "phien": None,
    "dice_1": None,
    "dice_2": None,
    "dice_3": None,
    "dice_4": None,
    "tong_do": None,
    "ket_qua": None,
    "cua_thang": [],
    "jackpot": None,
    "total_bet": {
        "odd": None,
        "even": None,
        "three_up": None,
        "three_down": None,
        "four_up": None,
        "four_down": None,
        "sap_doi": None,
    },
    "phrase": None,
    "elapsed": None,
    "update_at": None,
}
history_xocdia = deque(maxlen=MAX_HISTORY)

_last_session = None


# ================== UTILS ==================
def get_utc7():
    return datetime.now(timezone(timedelta(hours=7))).strftime("%Y-%m-%d %H:%M:%S")


def classify_sedie(d1, d2, d3, d4):
    """Phân loại theo quy ước: 1 = Đỏ (Sấp), 0 = Trắng (Ngửa)."""
    tong_do = d1 + d2 + d3 + d4
    if tong_do == 4:
        return "4 đỏ"
    elif tong_do == 0:
        return "4 trắng"
    elif tong_do == 3:
        return "3 đỏ 1 trắng"
    elif tong_do == 1:
        return "1 đỏ 3 trắng"
    else:
        return "2 đỏ 2 trắng"


def cua_thang_list(d1, d2, d3, d4):
    """Trả về danh sách cửa thắng theo quy ước phổ biến."""
    tong_do = d1 + d2 + d3 + d4
    thang = []

    if tong_do == 4:
        thang.append("4 trên")
    elif tong_do == 0:
        thang.append("4 dưới")
    elif tong_do == 3:
        thang.append("3 trên")
    elif tong_do == 1:
        thang.append("3 dưới")

    if tong_do % 2 == 0:
        thang.append("Chẵn")
    else:
        thang.append("Lẻ")

    # Quy ước "Sấp đôi" = 2 đỏ 2 trắng (cần xác nhận với nhà cái)
    if tong_do == 2:
        thang.append("Sấp đôi")

    return thang


def add_to_history(history: deque, result: dict):
    if history and history[0].get("phien") == result.get("phien"):
        return
    history.appendleft(result.copy())


# ================== PARSE ==================
def parse_signalr_message(raw: str):
    """
    Parse message SignalR.
    Server có thể gửi:
      - Nhiều message nối bằng \x1e
      - Message dạng {"C":..., "M":[...]}
      - Message dạng {"M":"...","H":"...","I":...} (response)
      - Message dạng {"R":...} hoặc {"I":...} (invocation/keepalive)
    """
    global _last_session

    if not raw:
        return

    # Tách theo record separator
    for chunk in raw.split(RS):
        chunk = chunk.strip()
        if not chunk:
            continue

        try:
            data = json.loads(chunk)
        except json.JSONDecodeError:
            print(f"[XOCDIA][WARN] Không parse được JSON: {chunk[:200]}")
            continue

        if not isinstance(data, dict):
            continue

        # Chỉ quan tâm message có "M" là mảng (server push)
        messages = data.get("M")
        if not isinstance(messages, list):
            continue

        for m in messages:
            if not isinstance(m, dict):
                continue
            if m.get("H") != "sedieLiveHub":
                continue
            if m.get("M") != "startActionTimer":
                continue

            _handle_start_action_timer(m)


def _handle_start_action_timer(m):
    """Xử lý message sedieLiveHub/startActionTimer."""
    global _last_session

    args = m.get("A")
    if not isinstance(args, list) or len(args) < 1:
        return

    payload = args[0]
    if not isinstance(payload, dict):
        return

    session_id = payload.get("SessionID")
    result = payload.get("Result")
    if session_id is None or not isinstance(result, dict):
        return

    # Chống trùng phiên
    if session_id == _last_session:
        return

    d1 = result.get("Dice1")
    d2 = result.get("Dice2")
    d3 = result.get("Dice3")
    d4 = result.get("Dice4")

    if None in (d1, d2, d3, d4):
        return

    # Validate: chỉ 0 hoặc 1
    if not all(x in (0, 1) for x in (d1, d2, d3, d4)):
        print(f"[XOCDIA][INVALID] Dice không hợp lệ: {d1}-{d2}-{d3}-{d4}")
        return

    _last_session = session_id
    tong_do = d1 + d2 + d3 + d4
    ket_qua = classify_sedie(d1, d2, d3, d4)

    latest_xocdia.update({
        "phien": session_id,
        "dice_1": d1,
        "dice_2": d2,
        "dice_3": d3,
        "dice_4": d4,
        "tong_do": tong_do,
        "ket_qua": ket_qua,
        "cua_thang": cua_thang_list(d1, d2, d3, d4),
        "jackpot": payload.get("Jackpot"),
        "total_bet": {
            "odd": payload.get("TotalBetOdd"),
            "even": payload.get("TotalBetEven"),
            "three_up": payload.get("TotalBetThreeUp"),
            "three_down": payload.get("TotalBetThreeDown"),
            "four_up": payload.get("TotalBetFourUp"),
            "four_down": payload.get("TotalBetFourDown"),
            "sap_doi": payload.get("TotalBetSapDoi"),
        },
        "phrase": payload.get("Phrase"),
        "elapsed": payload.get("Elapsed"),
        "update_at": get_utc7(),
    })
    add_to_history(history_xocdia, latest_xocdia)

    print(
        f"[XOCDIA][✅ UPDATE] Phiên {session_id} | "
        f"{d1}-{d2}-{d3}-{d4} | Tổng đỏ={tong_do} | "
        f"{ket_qua} | {latest_xocdia['update_at']}"
    )


# ================== WEBSOCKET ==================
async def ping_loop(ws):
    try:
        while True:
            await asyncio.sleep(PING_INTERVAL)
            await ws.send(PING_MESSAGE + RS)
            print(f"[PING] {PING_MESSAGE}")
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"[PING ERROR] {e}")


async def websocket_client():
    while True:
        try:
            print(f"[WS] Kết nối SignalR...")

            ws_version_str = getattr(websockets, "__version__", "0")
            try:
                major = int(ws_version_str.split(".")[0])
            except Exception:
                major = 0

            kwargs = {
                "ping_interval": None,
                "max_size": 10 * 1024 * 1024,
                "open_timeout": 15,
            }
            if major >= 13:
                kwargs["additional_headers"] = WS_HEADERS
            else:
                kwargs["extra_headers"] = WS_HEADERS

            async with websockets.connect(WS_URL, **kwargs) as ws:
                print("[WS] Kết nối thành công!")

                # Gửi init messages (kèm RS)
                for i, msg in enumerate(INIT_MESSAGES):
                    await asyncio.sleep(0.4)
                    await ws.send(msg + RS)
                    print(f"[SEND] Init #{i}: {msg}")

                ping_task = asyncio.create_task(ping_loop(ws))

                try:
                    async for raw in ws:
                        print(f"[RECV] {raw[:500]}")
                        parse_signalr_message(raw)

                finally:
                    ping_task.cancel()
                    try:
                        await ping_task
                    except Exception:
                        pass

        except websockets.exceptions.InvalidStatus as e:
            print(f"[WS ERROR] HTTP {e.response.status_code} - retry 10s")
            await asyncio.sleep(10)
        except websockets.exceptions.ConnectionClosed as e:
            print(f"[WS CLOSED] {e} - retry 5s")
            await asyncio.sleep(5)
        except Exception as e:
            print(f"[WS ERROR] {e} - retry 5s")
            await asyncio.sleep(5)


def start_ws_thread():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(websocket_client())


# ================== ROUTES ==================
@app.route("/api/xocdiakubet", methods=["GET"])
def get_xocdia():
    return jsonify(latest_xocdia)


@app.route("/api/xocdiakubet/history", methods=["GET"])
@app.route("/api/history", methods=["GET"])
def get_xocdia_history():
    return jsonify({
        "total": len(history_xocdia),
        "max": MAX_HISTORY,
        "history": list(history_xocdia),
    })


@app.route("/", methods=["GET"])
def index():
    return jsonify({
        "name": "XocDia Live Hub - SignalR",
        "version": "1.0",
        "endpoints": {
            "/api/xocdiakubet": "Xóc Đĩa - phiên mới nhất",
            "/api/xocdiakubet/history": f"Xóc Đĩa - {MAX_HISTORY} phiên gần nhất",
            "/api/history": "Alias của /api/xocdiakubet/history",
        },
        "update_at": get_utc7(),
    })


def run_flask():
    app.run(host="0.0.0.0", port=FLASK_PORT, debug=False, use_reloader=False)


# ================== MAIN ==================
if __name__ == "__main__":
    t_ws = threading.Thread(target=start_ws_thread, daemon=True)
    t_ws.start()

    print(f"[FLASK] http://0.0.0.0:{FLASK_PORT}/api/xocdiakubet           (mới nhất)")
    print(f"[FLASK] http://0.0.0.0:{FLASK_PORT}/api/xocdiakubet/history   ({MAX_HISTORY} phiên)")
    print(f"[FLASK] http://0.0.0.0:{FLASK_PORT}/api/history                (alias)")

    run_flask()