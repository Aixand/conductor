import { AsyncLocalStorage } from "node:async_hooks";
import { denied } from "./host-owner.js";

const interval = 45_000;
type Validation = {
  lease: BindingLease;
  signal: AbortSignal;
  epoch: number;
  expires: number;
};
const foreground = new AsyncLocalStorage<Validation>();

// Host commands serialize per binding. A large plan can occupy the queue longer
// than one binding lease. Only its live request may recheck the project in
// place. Ticks still need an independent, external renewal.
export class BindingLease {
  private expires = 0;
  private epoch = 0;

  constructor(private readonly verify: () => Promise<void>) {}

  renew() {
    this.expires = Date.now() + interval;
  }
  revoke() {
    this.epoch++;
    this.expires = 0;
  }
  active() {
    const command = foreground.getStore();
    if (command?.lease !== this) return this.expires > Date.now();
    return (
      command.epoch === this.epoch &&
      !command.signal.aborted &&
      command.expires > Date.now()
    );
  }
  async validate<T>(signal: AbortSignal, execute: () => Promise<T>) {
    const command = {
      lease: this,
      signal,
      epoch: this.epoch,
      expires: this.expires,
    };
    try {
      return await foreground.run(command, execute);
    } finally {
      command.expires = 0;
    }
  }
  async checkpoint() {
    const command = foreground.getStore();
    if (command?.lease !== this) return;
    if (!this.active()) denied();
    if (command.expires - Date.now() > interval / 2) return;
    await this.verify();
    if (!this.active()) denied();
    command.expires = Date.now() + interval;
  }
}
