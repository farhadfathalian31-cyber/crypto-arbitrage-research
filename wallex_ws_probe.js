const client = require("socket.io-client");
const io = client.io || client;
const https = require("https");

console.log("PACKAGE VERSION:",
  require("socket.io-client/package.json").version);
console.log("CLIENT TYPE:", typeof io);

https.get("https://api.wallex.ir", response => {
  console.log("HTTPS STATUS:", response.statusCode);
  response.resume();

  const socket = io("https://api.wallex.ir", {
    transports: ["websocket"],
    reconnection: false,
    timeout: 15000
  });

  socket.on("connect", () => {
    console.log("CONNECTED:", socket.id);

    socket.emit("subscribe", {
      channel: "USDTTMN@sellDepth"
    });

    socket.emit("subscribe", {
      channel: "USDTTMN@buyDepth"
    });

    socket.on("Broadcaster", (channel, data) => {
      console.log("MESSAGE:", channel, JSON.stringify(data));
    });
  });

  socket.on("connect_error", error => {
    console.log("SOCKET ERROR:", error.message);
    console.log("ERROR DESCRIPTION:", error.description || null);
  });

  setTimeout(() => socket.disconnect(), 30000);
}).on("error", error => {
  console.log("HTTPS ERROR:", error.message);
});
