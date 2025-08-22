import uasyncio as asyncio
import machine
import time
import network
import socket
import ure
from machine import UART, Pin

# -------- CONFIG ----------
SSID = "PicoW-HC05"
PASSWORD = "pico12345"
LED_PIN = 15
BUTTON_PIN = 14         # Push button pin
UART_TX_PIN = 0
UART_RX_PIN = 1
UART_BAUD = 9600
# --------------------------

led = Pin(LED_PIN, Pin.OUT)
button = Pin(BUTTON_PIN, Pin.IN, Pin.PULL_UP)
uart = UART(0, baudrate=UART_BAUD, tx=Pin(UART_TX_PIN), rx=Pin(UART_RX_PIN))

state = {"led": False}
sse_clients = set()

# -------------------- NETWORK (AP mode) --------------------
wlan = network.WLAN(network.AP_IF)
wlan.active(True)
wlan.config(essid=SSID, password=PASSWORD)
print("AP started, SSID:", SSID)

# -------------------- UTIL --------------------
def set_led(val):
    state["led"] = bool(val)
    led.value(1 if state["led"] else 0)
    payload = "ON" if state["led"] else "OFF"
    try:
        uart.write("STATE {}\n".format(payload))
    except Exception as e:
        print("UART write error:", e)
    asyncio.create_task(broadcast_sse("state", payload))

async def toggle_led():
    set_led(not state["led"])

# -------------------- SSE helpers --------------------
async def send_sse(writer, event, data):
    try:
        await writer.awrite("event: {}\n".format(event))
        for line in str(data).splitlines():
            await writer.awrite("data: {}\n".format(line))
        await writer.awrite("\n")
    except Exception:
        raise

async def broadcast_sse(event, data):
    for w in list(sse_clients):
        try:
            await send_sse(w, event, data)
        except Exception:
            try:
                sse_clients.remove(w)
            except:
                pass

# -------------------- HTTP SERVER --------------------
HTML = """<!doctype html>
<html>
<head>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PicoW LED Control</title>
<style>
body{font-family: Arial, Helvetica, sans-serif; background:#0f172a; color:#e6eef8; display:flex;flex-direction:column;align-items:center;justify-content:center;height:100vh;margin:0}
.card{background:#0b1220;padding:20px;border-radius:12px;box-shadow:0 6px 18px rgba(0,0,0,0.6);width:90%;max-width:420px;text-align:center}
h1{margin:0 0 12px 0;font-size:20px}
#status{margin:8px 0; font-weight:600}
.button{padding:14px 30px;border-radius:10px;border:none;font-size:16px;cursor:pointer}
.on{background:#10b981;color:white}
.off{background:#ef4444;color:white}
.small{font-size:13px;color:#99a3b2;margin-top:8px}
</style>
</head>
<body>
<div class="card">
  <h1>Pico W LED</h1>
  <div id="status">Connecting…</div>
  <button id="btn" class="button off">Toggle</button>
  <div class="small">You can also control the LED via Bluetooth or Push Button</div>
</div>

<script>
const status = document.getElementById('status');
const btn = document.getElementById('btn');

function updateUI(s) {
  if (s === 'ON') {
    status.innerText = 'LED: ON';
    btn.innerText = 'Turn OFF';
    btn.className = 'button on';
  } else {
    status.innerText = 'LED: OFF';
    btn.innerText = 'Turn ON';
    btn.className = 'button off';
  }
}

btn.addEventListener('click', async ()=> {
  try{
    await fetch('/toggle', {method:'POST'});
  }catch(e){ console.error(e) }
});

// SSE
const es = new EventSource('/events');
es.addEventListener('state', function(e){
  updateUI(e.data);
});
es.onopen = function(){ console.log('SSE opened'); };
es.onerror = function(e){ console.log('SSE error', e); status.innerText='Connection lost'; };
</script>
</body>
</html>
"""

async def handle_client(reader, writer):
    try:
        req = await reader.readline()
        if not req:
            await writer.aclose()
            return
        rline = req.decode().strip()
        method, path, proto = rline.split()
        while True:
            h = await reader.readline()
            if not h or h == b'\r\n':
                break

        if path == '/':
            await writer.awrite('HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n'.format(len(HTML)))
            await writer.awrite(HTML)
            await writer.aclose()
            return

        if path.startswith('/toggle') and method == 'POST':
            await writer.awrite('HTTP/1.1 204 No Content\r\n\r\n')
            await writer.aclose()
            await toggle_led()
            return

        if path == '/events' and method == 'GET':
            await writer.awrite('HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n')
            await send_sse(writer, "state", state["led"] and "ON" or "OFF")
            sse_clients.add(writer)
            try:
                while True:
                    await asyncio.sleep(60)
            except asyncio.CancelledError:
                pass
            finally:
                try:
                    sse_clients.remove(writer)
                except:
                    pass
            return

        await writer.awrite('HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n\r\nNot Found')
        await writer.aclose()
    except Exception as e:
        try:
            await writer.aclose()
        except:
            pass

# -------------------- UART (Bluetooth) --------------------
async def uart_task():
    buf = b""
    while True:
        await asyncio.sleep_ms(50)
        if uart.any():
            try:
                data = uart.read()
                if not data:
                    continue
                buf += data
                if b'\n' in buf:
                    lines = buf.split(b'\n')
                    for ln in lines[:-1]:
                        cmd = ln.strip().decode().upper()
                        print("Got from BT:", cmd)
                        if cmd == 'ON':
                            set_led(True)
                        elif cmd == 'OFF':
                            set_led(False)
                        elif cmd == 'TOGGLE':
                            set_led(not state["led"])
                        else:
                            uart.write("ERR Unknown: {}\n".format(cmd))
                    buf = lines[-1]
            except Exception as e:
                print("UART read error", e)

# -------------------- BUTTON Task --------------------
async def button_task():
    button_pressed = False
    debounce_delay = 50  # milliseconds

    while True:
        await asyncio.sleep_ms(10)
        if button.value() == 0:  # Button is pressed (active low)
            if not button_pressed:
                print("Button Pressed!")
                button_pressed = True
                await toggle_led()
                await asyncio.sleep_ms(debounce_delay)  # debounce
        else:
            button_pressed = False


# -------------------- MAIN --------------------
async def main():
    set_led(False)
    print("Starting server...")
    server = await asyncio.start_server(handle_client, "0.0.0.0", 80)
    asyncio.create_task(uart_task())
    asyncio.create_task(button_task())
    await server.wait_closed()

try:
    asyncio.run(main())
finally:
    asyncio.new_event_loop()

