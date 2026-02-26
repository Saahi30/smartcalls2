import { PipecatClient } from "@pipecat-ai/client-js";
import { WebSocketTransport } from "@pipecat-ai/websocket-transport";

const statusEl = document.getElementById("status") as HTMLElement;
const connectBtn = document.getElementById("connectBtn") as HTMLButtonElement;
const disconnectBtn = document.getElementById("disconnectBtn") as HTMLButtonElement;

// Initialize the WebSocket Transport connecting to localhost:8000/ws_browser
const transport = new WebSocketTransport({
  url: "ws://localhost:8000/ws_browser"
});

const client = new PipecatClient({
  transport: transport,
  audio: {
    in: true,
    out: true
  },
  video: {
    in: false,
    out: false
  }
});

// Event Listeners
client.on("connected", () => {
  statusEl.textContent = "Status: Connected (Listening...)";
  statusEl.style.color = "green";
  connectBtn.disabled = true;
  disconnectBtn.disabled = false;
});

client.on("disconnected", () => {
  statusEl.textContent = "Status: Disconnected";
  statusEl.style.color = "black";
  connectBtn.disabled = false;
  disconnectBtn.disabled = true;
});

client.on("error", (e) => {
  statusEl.textContent = "Status: Error - " + e.message;
  statusEl.style.color = "red";
});

connectBtn.addEventListener("click", async () => {
  try {
    statusEl.textContent = "Status: Connecting...";
    await client.connect();
  } catch (e) {
    console.error("Failed to connect", e);
    statusEl.textContent = "Status: Connection Failed";
  }
});

disconnectBtn.addEventListener("click", async () => {
  await client.disconnect();
});
