can-outbox
==========

Frames on their way out to a CAN controller, each with its sender's tag, over
a confirmed channel of can-hal's (`ConfirmedTransmit` and `ReceiveEvents`):
queued until the controller has room, handed over in order, taken back on
request, and each sender told what became of its frame: sent (and when, by
the controller's clock), withdrawn, or failed, and why.

`no_std` with `alloc`, and it allocates nothing after it is made. It does no
I/O and knows nothing of the controller beyond the traits, nor of the
protocols above CAN, so the same code runs over any driver that implements
them.

What it is for:

- **Knowing a frame went.** A protocol that claims an address, for instance,
  may use it only once its claim was on the bus, and times what follows from
  when it was.
- **Taking frames back.** A node that loses its address, or whose message
  went stale, must not send what it queued under it. `retain` drops the frames
  still waiting and withdraws those the controller already has, as far as the
  controller can; each sender hears which went anyway.
- **Restarting the controller** (at a new bitrate, say) without losing a
  report: `begin_restart` pauses the outbox, and `try_restart` reconfigures
  once every frame handed over is reported, or at a deadline.

```rust,ignore
use core::time::Duration;
use can_outbox::{Event, Outbox};

// `channel`: a driver's confirmed channel; frames waiting: up to 16.
let mut outbox = Outbox::new(channel, 16);
outbox.push(frame, tag).ok();
outbox.flush()?;

while let Some(event) = outbox.next_event(Duration::from_millis(10))? {
    match event {
        Event::Sent(sent, tag) => { /* sent.at: when it was on the bus */ }
        Event::Withdrawn(frame, tag, certainty) => { /* taken back, or perhaps not */ }
        Event::Failed(frame, tag, why) => { /* not sent, and not tried again */ }
        Event::Received(received) => { /* a frame from the bus */ }
        _ => {}
    }
    outbox.flush()?;
}
```

For the one task that sees to the bus, reading what the channel reports as
well as sending: a reader and a writer apart would let a frame go while word
that its sender lost the right to send it waits to be read.

# can-hal

Confirmed transmission isn't in [can-hal-rs](https://github.com/can-hal-rs-contributors/can-hal-rs)
yet. This crate takes the traits from our fork's `aeolionics` branch
([aeolionics-rs/can-hal-rs](https://github.com/aeolionics-rs/can-hal-rs)),
which we mean to offer upstream, so it isn't on crates.io until can-hal-rs
releases them. Drivers that implement them today:

- [can-hal-embedded](https://github.com/aeolionics-rs/can-hal-embedded):
  ST's bxCAN and FDCAN, and Espressif's TWAI and TWAI-FD (esp-hal, and ESP-IDF).
- [pic32c-hal](https://github.com/aeolionics-rs/pic32c-hal)'s M_CAN driver.
- [can_usb_rs](https://github.com/aeolionics-rs/can_usb_rs)'s gs_usb and
  Kvaser USB adapters, on its `aeolionics-can-hal` branch.

To build against changes to the fork not yet pushed, point it at a checkout
beside this one in an untracked `.cargo/local.toml`, which
`.cargo/config.toml` includes if it's there:

```toml
[patch."https://github.com/aeolionics-rs/can-hal-rs"]
can-hal-rs = { path = "../can-hal-rs/can-hal" }
```

# Licence

MIT OR Apache-2.0, at your option.
