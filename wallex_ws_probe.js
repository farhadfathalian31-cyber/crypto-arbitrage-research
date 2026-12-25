const io = require("socket.io-client");
const fs = require("fs");

const SYMBOL = "USDTTMN";
const DURATION_MS = 5 * 60 * 1000;

const socket = io("https://api.wallex.ir", {
  transports: ["websocket"],
  reconnection: false,
  timeout: 15000
});

const output = fs.createWriteStream("wallex_ws_probe.jsonl");

const counts = {
  buyDepth: 0,
  sellDepth: 0
};

let connected = false;

function log(record) {
  output.write(JSON.stringify({
    local_receive_time: new Date().toISOString(),
    ...record
  }) + "\n");
}

socket.on("connect", () => {
  connected = true;
  console.log("CONNECTED:", socket.id);

  socket.emit("subscribe", {
    channel: `${SYMBOL}@buyDepth`
  });

  socket.emit("subscribe", {
    channel: `${SYMBOL}@sellDepth`
  });

  socket.on("Broadcaster", (channel, data) => {
    let key;

    if (channel === `${SYMBOL}@buyDepth`) {
      key = "buyDepth";
    } else if (channel === `${SYMBOL}@sellDepth`) {
      key = "sellDepth";
    } else {
      return;
    }

    counts[key]++;

    log({
      channel,
      data,
      payload_timestamp:
        data && (
          data.timestamp ||
          data.lastUpdate ||
          data.time
        ) || null
    });

    console.log("MESSAGE:", channel, counts[key]);
  });
});

socket.on("connect_error", error => {
  console.error("CONNECT_ERROR:", error.message);
});

socket.on("disconnect", reason => {
  console.log("DISCONNECTED:", reason);
});

setTimeout(() => {
  log({
    type: "FINAL_SUMMARY",
    connected,
    symbol: SYMBOL,
    duration_seconds: DURATION_MS / 1000,
    counts
  });

  console.log("FINAL RESULT:", {
    connected,
    counts
  });

  socket.disconnect();
  output.end();
}, DURATION_MS);
