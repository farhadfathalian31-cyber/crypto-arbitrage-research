const { io } = require("socket.io-client");
const fs = require("fs");

const SYMBOL = "USDTTMN";
const DURATION_MS = 5 * 60 * 1000;

const socket = io("https://api.wallex.ir", {
  transports: ["websocket"],
  reconnection: false,
  timeout: 15000
});

const output = fs.createWriteStream("wallex_ws_probe.jsonl");

let received = {
  buyDepth: 0,
  sellDepth: 0
};

let firstMessage = {
  buyDepth: null,
  sellDepth: null
};

function log(record) {
  output.write(JSON.stringify({
    local_receive_time: new Date().toISOString(),
    ...record
  }) + "\n");
}

socket.on("connect", () => {
  console.log("CONNECTED:", socket.id);

  socket.emit("subscribe", {
    channel: `${SYMBOL}@buyDepth`
  });

  socket.emit("subscribe", {
    channel: `${SYMBOL}@sellDepth`
  });
});

socket.on("Broadcaster", (channel, data) => {
  if (channel === `${SYMBOL}@buyDepth`) {
    received.buyDepth++;
  } else if (channel === `${SYMBOL}@sellDepth`) {
    received.sellDepth++;
  } else {
    return;
  }

  if (!firstMessage[channel.includes("buyDepth")
    ? "buyDepth" : "sellDepth"]) {
    const key = channel.includes("buyDepth")
      ? "buyDepth" : "sellDepth";

    firstMessage[key] = data;
  }

  log({
    channel,
    data,
    exchange_timestamp_present:
      Boolean(data && (data.timestamp || data.lastUpdate))
  });
});

socket.on("connect_error", error => {
  console.error("CONNECT_ERROR:", error.message);
});

socket.on("disconnect", reason => {
  console.log("DISCONNECTED:", reason);
});

setTimeout(() => {
  console.log("RESULT:", JSON.stringify({
    symbol: SYMBOL,
    duration_seconds: DURATION_MS / 1000,
    received,
    first_message: firstMessage
  }, null, 2));

  log({
    type: "FINAL_SUMMARY",
    symbol: SYMBOL,
    received,
    first_message: firstMessage
  });

  socket.disconnect();
  output.end();
}, DURATION_MS);
