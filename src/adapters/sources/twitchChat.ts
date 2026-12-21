// Read-only Twitch chat over IRC-on-WebSocket. Anonymous "justinfan" login needs no token.
//
// Survives long sessions:
//   • answers server PINGs, and sends its own PING every 60s — no PONG in 15s = dead socket → reconnect
//   • obeys the server's RECONNECT command (Twitch sends it before maintenance restarts)
//   • exponential backoff 1s → 30s on failures, reset after a successful login
import { createLogger } from "../../core/logger.js";

const log = createLogger("twitch-chat");

export interface ChatLine {
  wallMs: number;
  user: string;
  text: string;
}

export class TwitchChat {
  private ws?: WebSocket;
  private closedByUs = false;
  private backoffMs: number;
  private pingTimer?: NodeJS.Timeout;
  private pongDeadline?: NodeJS.Timeout;
  private reconnectTimer?: NodeJS.Timeout;
  connected = false;
  reconnects = 0;

  constructor(
    private channel: string,
    private onLine: (l: ChatLine) => void,
    private url = process.env.MG_TWITCH_IRC_URL ?? "wss://irc-ws.chat.twitch.tv:443",
    private timing = { pingEveryMs: 60_000, pongTimeoutMs: 15_000, maxBackoffMs: 30_000 },
  ) {
    this.backoffMs = this.initialBackoff();
  }
  private initialBackoff() {
    return Math.min(1000, this.timing.maxBackoffMs);
  }

  connect() {
    this.closedByUs = false;
    const ws = new WebSocket(this.url);
    this.ws = ws;
    ws.onopen = () => {
      ws.send("CAP REQ :twitch.tv/tags twitch.tv/commands");
      ws.send("PASS SCHMOOPIIE");
      ws.send(`NICK justinfan${10000 + Math.floor(Math.random() * 80000)}`);
      ws.send(`JOIN #${this.channel.toLowerCase()}`);
    };
    ws.onmessage = (ev) => {
      for (const raw of String(ev.data).split("\r\n").filter(Boolean)) this.handle(raw);
    };
    ws.onclose = () => this.dropped("closed");
    ws.onerror = () => {}; // onclose follows
  }

  private handle(raw: string) {
    // optional @tags prefix, then optional :prefix, then COMMAND params
    let rest = raw;
    if (rest.startsWith("@")) rest = rest.slice(rest.indexOf(" ") + 1);
    let prefix = "";
    if (rest.startsWith(":")) {
      prefix = rest.slice(1, rest.indexOf(" "));
      rest = rest.slice(rest.indexOf(" ") + 1);
    }
    const cmd = rest.split(" ", 1)[0];
    switch (cmd) {
      case "PING":
        this.ws?.send(`PONG ${rest.slice(5)}`);
        break;
      case "PONG":
        clearTimeout(this.pongDeadline);
        break;
      case "001": // welcome = logged in
        this.connected = true;
        this.backoffMs = this.initialBackoff();
        this.startKeepalive();
        log.info("connected", { channel: this.channel, reconnects: this.reconnects });
        break;
      case "RECONNECT":
        log.info("server asked us to reconnect");
        this.ws?.close();
        break;
      case "PRIVMSG": {
        const i = rest.indexOf(" :");
        if (i >= 0) this.onLine({ wallMs: Date.now(), user: prefix.split("!")[0], text: rest.slice(i + 2) });
        break;
      }
    }
  }

  private startKeepalive() {
    clearInterval(this.pingTimer);
    this.pingTimer = setInterval(() => {
      if (this.ws?.readyState !== WebSocket.OPEN) return;
      this.ws.send("PING :mg-keepalive");
      clearTimeout(this.pongDeadline);
      this.pongDeadline = setTimeout(() => {
        log.warn("no PONG — socket is dead, reconnecting");
        this.ws?.close();
        this.dropped("pong timeout"); // close() on a dead socket may never fire onclose
      }, this.timing.pongTimeoutMs);
    }, this.timing.pingEveryMs);
  }

  private dropped(why: string) {
    clearInterval(this.pingTimer);
    clearTimeout(this.pongDeadline);
    if (this.ws) {
      this.ws.onclose = null;
      this.ws.onmessage = null;
    }
    this.ws = undefined;
    this.connected = false;
    if (this.closedByUs || this.reconnectTimer) return;
    this.reconnects++;
    log.warn("disconnected, will reconnect", { why, inMs: this.backoffMs });
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      this.connect();
    }, this.backoffMs);
    this.backoffMs = Math.min(this.timing.maxBackoffMs, this.backoffMs * 2);
  }

  close() {
    this.closedByUs = true;
    clearInterval(this.pingTimer);
    clearTimeout(this.pongDeadline);
    clearTimeout(this.reconnectTimer);
    this.ws?.close();
  }
}
