// The live connection (ADR 016, decision 4): the hub only rings, "changed('alerts')", and the page
// re-reads through the API. It also re-reads after every (re)connect, since a ring sent while it was
// away is gone.
import { HttpTransportType, HubConnectionBuilder, LogLevel } from "@microsoft/signalr";

export type LiveState = "connecting" | "live" | "reconnecting" | "offline";

export interface LiveHandlers {
  /** A panel's data changed: re-read it. */
  changed(panel: string): void;
  /** Connected, first time or again: re-read everything. */
  connected(): void;
  state(state: LiveState): void;
}

export interface Live {
  stop(): Promise<void>;
}

export type Connect = (handlers: LiveHandlers) => Live;

/** 1 s after the first failure, doubling to 30 s, for as long as the page is open. */
export const retryDelay = (failures: number) => Math.min(30_000, 1_000 * 2 ** failures);

export const connectHub: Connect = ({ changed, connected, state }) => {
  const hub = new HubConnectionBuilder()
    .withUrl("/hub", { transport: HttpTransportType.WebSockets })
    .withAutomaticReconnect({ nextRetryDelayInMilliseconds: (c) => retryDelay(c.previousRetryCount) })
    .configureLogging(LogLevel.Warning)
    .build();
  hub.on("changed", (panel: unknown) => {
    if (typeof panel === "string") changed(panel);
  });
  hub.onreconnecting(() => state("reconnecting"));
  hub.onreconnected(() => {
    state("live");
    connected();
  });
  hub.onclose(() => state("offline"));

  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  // The first start is not covered by automatic reconnect: retried here the same way.
  const start = (failures: number) => {
    state(failures === 0 ? "connecting" : "offline");
    hub.start().then(
      () => {
        if (stopped) return void hub.stop();
        state("live");
        connected();
      },
      () => {
        if (!stopped) timer = setTimeout(() => start(failures + 1), retryDelay(failures));
      },
    );
  };
  start(0);
  return {
    async stop() {
      stopped = true;
      clearTimeout(timer);
      await hub.stop();
    },
  };
};
