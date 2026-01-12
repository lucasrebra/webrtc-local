const logEl = document.getElementById("log");
const log = (...a) => (logEl.textContent += a.join(" ") + "\n");

const roomEl = document.getElementById("room");
const startBtn = document.getElementById("start");
const localVideo = document.getElementById("local");
const remoteVideo = document.getElementById("remote");

let ws, pc;

startBtn.onclick = async () => {
  startBtn.disabled = true;
  const roomId = roomEl.value.trim() || "demo";

  ws = new WebSocket(`ws://${location.host}`);
  ws.onopen = () => {
    ws.send(JSON.stringify({ type: "join", role: "browser", roomId }));
    log("WS connected, joined room:", roomId);
  };

  ws.onmessage = async (ev) => {
    const msg = JSON.parse(ev.data);

    if (msg.type === "joined") {
      log("Joined as browser. workerReady:", msg.workerReady);
      // capturar y crear peer
      await startWebRTC();
      return;
    }
    if (msg.type === "worker-ready") log("Worker ready.");
    if (msg.type === "worker-left") log("Worker left.");
    if (msg.type === "answer") {
      await pc.setRemoteDescription(msg.sdp);
      log("Answer set.");
    }
    if (msg.type === "ice") {
      try { await pc.addIceCandidate(msg.candidate); } catch (e) { log("ICE add error:", e); }
    }
    if (msg.type === "error") log("ERROR:", msg.message);
  };

  async function startWebRTC() {
    pc = new RTCPeerConnection({ iceServers: [{ urls: "stun:stun.l.google.com:19302" }] });

    pc.onicecandidate = (e) => {
      if (e.candidate) ws.send(JSON.stringify({ type: "ice", candidate: e.candidate }));
    };
    pc.ontrack = (e) => { remoteVideo.srcObject = e.streams[0]; };

    const stream = await navigator.mediaDevices.getUserMedia({ video: true, audio: false });
    localVideo.srcObject = stream;
    for (const t of stream.getTracks()) pc.addTrack(t, stream);

    const offer = await pc.createOffer();
    await pc.setLocalDescription(offer);

    ws.send(JSON.stringify({ type: "offer", sdp: pc.localDescription }));
    log("Offer sent.");
  }
};
