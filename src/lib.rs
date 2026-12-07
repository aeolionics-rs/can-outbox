// SPDX-FileCopyrightText: 2026-2026. Aeolionics, LLC
//
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Frames on their way out to a CAN controller, each with a tag of its sender's, over a confirmed
//! channel of `can-hal`'s ([`ConfirmedTransmit`] and [`ReceiveEvents`]). An [`Outbox`] keeps them
//! waiting until the channel has room, hands them over in order, takes back on request those a
//! sender may no longer send, and tells each sender what became of its frame, by its tag, among
//! the frames received ([`Event`]).
//!
//! It knows nothing of the controller beyond the traits, nor of the protocols above CAN. A
//! sender either queues frames ([`push`](Outbox::push), then [`flush`](Outbox::flush)), or makes
//! one only when there is room for it and hands it straight over
//! ([`has_room`](Outbox::has_room), [`send_now`](Outbox::send_now)).
//!
//! It allocates nothing after it is made: frames waiting are kept up to the capacity it is given,
//! and those handed over up to the channel's.
//!
//! For the one task that sees to the bus, reading what the channel reports as well as sending: a
//! reader and a writer apart would let a frame go while word that its sender lost the right to
//! send it waits to be read.

#![no_std]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::collections::VecDeque;
use core::time::Duration;

use can_hal::{Abort, AbortError, BusErrorKind, BusState, ConfirmedTransmit, Event as Reported, Failure, Outcome, ReceiveEvents, TransmitId, TryTransmitError};

/// A frame and when it was on the bus, on the channel's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stamped<F, S> {
    pub frame: F,
    pub at: S,
}

/// What happened on the bus, or to a frame handed over: frames `F`, tags `T`, times `S`. More
/// kinds may come, as they do in can-hal's events.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event<F, T, S> {
    /// A frame was received.
    Received(Stamped<F, S>),
    /// A frame went, with its sender's tag: taken back too late, perhaps.
    Sent(Stamped<F, S>, T),
    /// A frame taken back ([`Outbox::retain`]) was withdrawn, with how certain that is.
    Withdrawn(F, T, Abort),
    /// A frame was not confirmed sent, and won't be tried again, with why.
    Failed(F, T, Failure),
    /// The controller's error state changed.
    BusStateChanged(BusState),
    /// The controller's error warning was set (`true`) or cleared, an error counter having
    /// crossed the warning level, as the channel reports it.
    ErrorWarning(bool),
    /// A bus error, when the channel reports them.
    BusError(BusErrorKind),
}

/// A restart of the channel's controller on its way ([`Outbox::begin_restart`]), to go ahead once
/// the channel has reported every frame handed over, or by `I`, a deadline on the caller's clock.
#[must_use = "a restart left unfinished leaves the outbox paused"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restart<I> {
    by: I,
}

impl<I> Restart<I> {
    /// When it goes ahead with frames still handed over: for a caller working out how long it may
    /// wait for the next event.
    pub fn by(&self) -> &I {
        &self.by
    }
}

/// A frame handed to the channel: its id there, the frame and its tag, and whether its sender
/// took it back.
struct Handed<F, T> {
    id: TransmitId,
    frame: F,
    tag: T,
    withdrawn: bool,
}

/// Frames waiting for a confirmed channel `C`, and those handed to it, each with a tag `T`.
pub struct Outbox<C, F, T> {
    channel: C,
    waiting: VecDeque<(F, T)>,
    capacity: usize,
    /// Oldest first, as the channel reports them.
    handed: VecDeque<Handed<F, T>>,
    paused: bool,
}

/// The errors of handing frames to a channel `C`, and of reading what it reports.
type TransmitError<C, F> = <C as ConfirmedTransmit<F>>::Error;
type ReceiveError<C, F> = <C as ReceiveEvents<F>>::Error;
/// This outbox's events, on the channel's clock.
type EventOf<C, F, T> = Event<F, T, <C as ReceiveEvents<F>>::Timestamp>;
/// A frame [`Outbox::send_now`] couldn't hand over: the frame and its tag, with why.
type NotSent<C, F, T> = (F, T, TryTransmitError<TransmitError<C, F>>);
/// The next event, if any, as the readers return it.
type NextEvent<C, F, T> = Result<Option<EventOf<C, F, T>>, ReceiveError<C, F>>;

impl<C, F, T> Outbox<C, F, T>
where
    C: ConfirmedTransmit<F> + ReceiveEvents<F>,
{
    /// An outbox for `channel` that keeps up to `capacity` frames waiting: 0 for a sender that only
    /// ever hands frames straight over.
    pub fn new(channel: C, capacity: usize) -> Self {
        let handed = VecDeque::with_capacity(channel.capacity());
        Outbox {
            channel,
            waiting: VecDeque::with_capacity(capacity),
            capacity,
            handed,
            paused: false,
        }
    }

    /// The channel itself: to start, stop or recover its controller, or read its state.
    pub fn channel(&self) -> &C {
        &self.channel
    }

    pub fn channel_mut(&mut self) -> &mut C {
        &mut self.channel
    }

    /// How many frames wait for room.
    pub fn waiting(&self) -> usize {
        self.waiting.len()
    }

    /// How many frames the channel has, not yet reported.
    pub fn handed(&self) -> usize {
        self.handed.len()
    }

    /// Whether nothing waits and the channel has nothing of this outbox's.
    pub fn is_idle(&self) -> bool {
        self.waiting.is_empty() && self.handed.is_empty()
    }

    /// Puts `frame` behind those waiting, or gives it back if there is no room.
    ///
    /// # Errors
    ///
    /// The outbox is full: the frame and its tag.
    pub fn push(&mut self, frame: F, tag: T) -> Result<(), (F, T)> {
        if self.waiting.len() >= self.capacity {
            return Err((frame, tag));
        }
        self.waiting.push_back((frame, tag));
        Ok(())
    }

    /// Whether the channel has room for another frame, as far as this outbox has heard, and the
    /// outbox isn't [paused](Self::pause).
    pub fn has_room(&self) -> bool {
        !self.paused && self.handed.len() < self.channel.capacity()
    }

    /// Hands `frame` straight to the channel, past any waiting: for a sender that only makes a
    /// frame when there is room for it, and wants it back otherwise.
    ///
    /// # Errors
    ///
    /// The channel's, as it can't take the frame ([`TryTransmitError::Full`] with no room, or the
    /// outbox paused): the frame and its tag, with why.
    pub fn send_now(&mut self, frame: F, tag: T) -> Result<(), NotSent<C, F, T>> {
        if self.paused {
            return Err((frame, tag, TryTransmitError::Full));
        }
        match self.channel.try_transmit(&frame) {
            Ok(id) => {
                self.handed.push_back(Handed { id, frame, tag, withdrawn: false });
                Ok(())
            }
            Err(e) => Err((frame, tag, e)),
        }
    }

    /// Hands waiting frames to the channel, in order, while it has room.
    ///
    /// # Errors
    ///
    /// The channel's, as it can't take a frame (its controller stopped, say): that frame stays
    /// first.
    pub fn flush(&mut self) -> Result<(), TransmitError<C, F>> {
        while self.has_room() {
            let Some((frame, _)) = self.waiting.front() else { break };
            match self.channel.try_transmit(frame) {
                Ok(id) => {
                    if let Some((frame, tag)) = self.waiting.pop_front() {
                        self.handed.push_back(Handed { id, frame, tag, withdrawn: false });
                    }
                }
                Err(TryTransmitError::Full) => break,
                Err(TryTransmitError::Backend(e)) => return Err(e),
            }
        }
        Ok(())
    }

    /// Keeps only the frames `keep` says: a sender takes back those it may no longer send (from an
    /// address it no longer holds, say). Those waiting are dropped, without a word. Those handed
    /// over are withdrawn as far as the channel can: each is reported [`Event::Withdrawn`], or
    /// [`Event::Sent`] if it went anyway, as it does if the channel can't withdraw frames.
    ///
    /// # Errors
    ///
    /// The first the channel gave, failing to ask for a frame back; the rest are asked for all
    /// the same.
    pub fn retain(&mut self, mut keep: impl FnMut(&F, &T) -> bool) -> Result<(), TransmitError<C, F>> {
        self.waiting.retain(|(frame, tag)| keep(frame, tag));
        let mut failed = None;
        for handed in &mut self.handed {
            if handed.withdrawn || keep(&handed.frame, &handed.tag) {
                continue;
            }
            match self.channel.abort(handed.id) {
                Ok(()) => handed.withdrawn = true,
                // It goes: its report says so.
                Err(AbortError::Unsupported) => {}
                Err(AbortError::Backend(e)) => {
                    failed.get_or_insert(e);
                }
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Stops handing frames over, so that the channel can be left to finish with those it has:
    /// to restart its controller at a new bitrate, say. [`has_room`](Self::has_room) says no,
    /// [`flush`](Self::flush) hands nothing over, and [`send_now`](Self::send_now) gives frames
    /// back, until [`resume`](Self::resume).
    pub fn pause(&mut self) {
        self.paused = true;
    }

    pub fn resume(&mut self) {
        self.paused = false;
    }

    pub fn is_paused(&self) -> bool {
        self.paused
    }

    /// Starts a restart of the channel's controller (a change of bitrate, say): pauses the outbox
    /// (see [`pause`](Self::pause)), so that the channel finishes with the frames it has and is
    /// handed no more. [`try_restart`](Self::try_restart) then restarts it once it has reported
    /// them all, or at `by`, whichever comes first.
    ///
    /// Two calls, not one: until the restart goes ahead the channel reports frames received and
    /// sent, which are the caller's, so the caller goes on reading them
    /// ([`poll_event`](Self::poll_event), [`next_event`](Self::next_event)) and tries the restart
    /// after each, waiting no later than [`Restart::by`].
    pub fn begin_restart<I>(&mut self, by: I) -> Restart<I> {
        self.paused = true;
        Restart { by }
    }

    /// Goes ahead with `restart` if the channel has reported every frame handed over, or `now` is
    /// at or past its deadline: runs `reconfigure` on the channel (to stop, set up and start its
    /// controller), resumes the outbox, whatever `reconfigure` returns, and returns that.
    /// Otherwise it gives `restart` back, the outbox still paused, to try again.
    ///
    /// Frames still handed over at the deadline are the channel's to report as it restarts (as
    /// abandoned, say); this outbox tells their senders when it does. A restart ends a
    /// [`pause`](Self::pause) of the caller's too.
    ///
    /// # Errors
    ///
    /// `restart`, given back, if it isn't time yet.
    pub fn try_restart<I: PartialOrd, R>(&mut self, restart: Restart<I>, now: &I, reconfigure: impl FnOnce(&mut C) -> R) -> Result<R, Restart<I>> {
        if !self.handed.is_empty() && *now < restart.by {
            return Err(restart);
        }
        let result = reconfigure(&mut self.channel);
        self.paused = false;
        Ok(result)
    }

    /// What happened next, if anything has, without waiting.
    ///
    /// # Errors
    ///
    /// The channel's, as it can't be read.
    pub fn poll_event(&mut self) -> NextEvent<C, F, T> {
        while let Some(reported) = self.channel.try_receive_event()? {
            if let Some(event) = self.event(reported) {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// What happens next, waiting up to `timeout` for it; `None` if nothing does, or the channel
    /// ends the wait early (see its [`ReceiveEvents::receive_event_timeout`]).
    ///
    /// # Errors
    ///
    /// The channel's, as it can't be read.
    pub fn next_event(&mut self, timeout: Duration) -> NextEvent<C, F, T> {
        loop {
            let Some(reported) = self.channel.receive_event_timeout(timeout)? else { return Ok(None) };
            if let Some(event) = self.event(reported) {
                return Ok(Some(event));
            }
        }
    }

    /// What the channel reported, as this outbox's event: `None` for a report of a frame it
    /// didn't hand over.
    fn event(&mut self, reported: Reported<F, <C as ReceiveEvents<F>>::Timestamp>) -> Option<EventOf<C, F, T>> {
        Some(match reported {
            Reported::Received(received) => {
                let at = received.timestamp().clone();
                Event::Received(Stamped { frame: received.into_frame(), at })
            }
            Reported::Transmitted { id, outcome } => {
                // The oldest, as the channel reports in the order frames were handed over.
                let index = if self.handed.front().is_some_and(|handed| handed.id == id) {
                    0
                } else {
                    self.handed.iter().position(|handed| handed.id == id)?
                };
                let Handed { frame, tag, .. } = self.handed.remove(index)?;
                match outcome {
                    Outcome::Sent(at) => Event::Sent(Stamped { frame, at }, tag),
                    Outcome::Aborted(abort) => Event::Withdrawn(frame, tag, abort),
                    Outcome::Failed(failure) => Event::Failed(frame, tag, failure),
                }
            }
            Reported::BusStateChanged(state) => Event::BusStateChanged(state),
            Reported::ErrorWarning(set) => Event::ErrorWarning(set),
            Reported::BusError(kind) => Event::BusError(kind),
            // A kind this crate doesn't know yet: passed over.
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::vec::Vec;

    use can_hal::{CanFrame, CanId, Timestamped};

    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct MockError;

    impl fmt::Display for MockError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("mock error")
        }
    }

    impl std::error::Error for MockError {}

    /// A channel with `capacity` slots that sends what it is given when told to, its time in
    /// microseconds; it reports in the order frames were handed over.
    struct Mock {
        capacity: usize,
        next_id: u32,
        /// Handed over and not yet sent, oldest first.
        pending: VecDeque<(TransmitId, CanFrame)>,
        reports: VecDeque<Reported<CanFrame, u64>>,
        sent: Vec<CanFrame>,
        now: u64,
        can_abort: bool,
        broken: bool,
    }

    impl Mock {
        fn new(capacity: usize) -> Self {
            Mock {
                capacity,
                next_id: 0,
                pending: VecDeque::new(),
                reports: VecDeque::new(),
                sent: Vec::new(),
                now: 0,
                can_abort: true,
                broken: false,
            }
        }

        fn outstanding(&self) -> usize {
            self.pending.len() + self.reports.iter().filter(|r| matches!(r, Reported::Transmitted { .. })).count()
        }

        /// The oldest frame pending goes on the bus, or fails.
        fn finish_one(&mut self, outcome: impl FnOnce(u64) -> Outcome<u64>) {
            if let Some((id, frame)) = self.pending.pop_front() {
                self.now += 130;
                let outcome = outcome(self.now);
                if matches!(outcome, Outcome::Sent(_)) {
                    self.sent.push(frame);
                }
                self.reports.push_back(Reported::Transmitted { id, outcome });
            }
        }

        fn send_one(&mut self) {
            self.finish_one(Outcome::Sent);
        }

        fn hear(&mut self, frame: CanFrame) {
            self.now += 130;
            self.reports.push_back(Reported::Received(Timestamped::new(frame, self.now)));
        }
    }

    impl ConfirmedTransmit<CanFrame> for Mock {
        type Error = MockError;

        fn capacity(&self) -> usize {
            self.capacity
        }

        fn try_transmit(&mut self, frame: &CanFrame) -> Result<TransmitId, TryTransmitError<MockError>> {
            if self.broken {
                return Err(TryTransmitError::Backend(MockError));
            }
            if self.outstanding() >= self.capacity {
                return Err(TryTransmitError::Full);
            }
            let id = TransmitId(self.next_id);
            self.next_id += 1;
            self.pending.push_back((id, frame.clone()));
            Ok(id)
        }

        fn abort(&mut self, id: TransmitId) -> Result<(), AbortError<MockError>> {
            if !self.can_abort {
                return Err(AbortError::Unsupported);
            }
            // Only the oldest pending, which hasn't started, as a controller with one buffer.
            if self.pending.front().is_some_and(|(pending, _)| *pending == id) {
                self.pending.pop_front();
                self.reports.push_back(Reported::Transmitted {
                    id,
                    outcome: Outcome::Aborted(Abort::Confirmed),
                });
            }
            Ok(())
        }
    }

    impl ReceiveEvents<CanFrame> for Mock {
        type Error = MockError;
        type Timestamp = u64;

        fn receive_event(&mut self) -> Result<Reported<CanFrame, u64>, MockError> {
            self.reports.pop_front().ok_or(MockError)
        }

        fn try_receive_event(&mut self) -> Result<Option<Reported<CanFrame, u64>>, MockError> {
            Ok(self.reports.pop_front())
        }

        fn receive_event_timeout(&mut self, _timeout: Duration) -> Result<Option<Reported<CanFrame, u64>>, MockError> {
            self.try_receive_event()
        }
    }

    fn frame(n: u8) -> CanFrame {
        CanFrame::new(CanId::new_extended(0x1CFF_F1FD).unwrap(), &[n]).unwrap()
    }

    fn events(outbox: &mut Outbox<Mock, CanFrame, u8>) -> Vec<Event<CanFrame, u8, u64>> {
        std::iter::from_fn(|| outbox.poll_event().unwrap()).collect()
    }

    #[test]
    fn frames_go_in_order_each_with_its_tag() {
        let mut outbox = Outbox::new(Mock::new(2), 8);
        for n in 1..=5 {
            outbox.push(frame(n), n).unwrap();
        }
        outbox.flush().unwrap();
        // Two handed over, the room the channel has; three waiting.
        assert_eq!((outbox.handed(), outbox.waiting()), (2, 3));

        let mut sent = Vec::new();
        while !outbox.is_idle() {
            outbox.channel_mut().send_one();
            for event in events(&mut outbox) {
                if let Event::Sent(Stamped { frame: f, at }, tag) = event {
                    assert_eq!(f, frame(tag));
                    sent.push((tag, at));
                }
            }
            outbox.flush().unwrap();
        }
        assert_eq!(sent, [(1, 130), (2, 260), (3, 390), (4, 520), (5, 650)]);
        assert_eq!(outbox.channel().sent, (1..=5).map(frame).collect::<Vec<_>>());
    }

    #[test]
    fn a_full_outbox_gives_frames_back() {
        let mut outbox = Outbox::new(Mock::new(1), 1);
        outbox.push(frame(1), 1).unwrap();
        assert_eq!(outbox.push(frame(2), 2), Err((frame(2), 2)));
    }

    #[test]
    fn frames_received_pass_through_with_their_times() {
        let mut outbox = Outbox::<_, _, u8>::new(Mock::new(1), 1);
        outbox.channel_mut().hear(frame(9));
        assert_eq!(events(&mut outbox), [Event::Received(Stamped { frame: frame(9), at: 130 })]);
    }

    #[test]
    fn taking_back_drops_waiting_frames_and_withdraws_handed_ones() {
        let mut outbox = Outbox::new(Mock::new(1), 4);
        outbox.push(frame(1), 1).unwrap();
        outbox.push(frame(2), 2).unwrap();
        outbox.push(frame(3), 3).unwrap();
        outbox.flush().unwrap();
        // 1 handed over; 2 and 3 waiting. Take back 1 and 2.
        outbox.retain(|_, tag| *tag == 3).unwrap();
        assert_eq!(outbox.waiting(), 1);
        assert_eq!(events(&mut outbox), [Event::Withdrawn(frame(1), 1, Abort::Confirmed)]);

        outbox.flush().unwrap();
        outbox.channel_mut().send_one();
        assert_eq!(events(&mut outbox), [Event::Sent(Stamped { frame: frame(3), at: 130 }, 3)]);
        assert_eq!(outbox.channel().sent, [frame(3)]);
    }

    #[test]
    fn a_frame_the_channel_cant_withdraw_is_reported_sent() {
        let mut outbox = Outbox::new(Mock::new(1), 1);
        outbox.channel_mut().can_abort = false;
        outbox.push(frame(1), 1).unwrap();
        outbox.flush().unwrap();
        outbox.retain(|_, _| false).unwrap();
        outbox.channel_mut().send_one();
        assert_eq!(events(&mut outbox), [Event::Sent(Stamped { frame: frame(1), at: 130 }, 1)]);
    }

    #[test]
    fn a_failed_frame_comes_back_with_its_tag() {
        let mut outbox = Outbox::new(Mock::new(1), 1);
        outbox.push(frame(1), 1).unwrap();
        outbox.flush().unwrap();
        outbox.channel_mut().finish_one(|_| Outcome::Failed(Failure::GaveUp));
        assert_eq!(events(&mut outbox), [Event::Failed(frame(1), 1, Failure::GaveUp)]);
        assert!(outbox.is_idle());
    }

    #[test]
    fn sending_straight_over_gives_the_frame_back_without_room() {
        let mut outbox = Outbox::new(Mock::new(1), 0);
        assert!(outbox.has_room());
        outbox.send_now(frame(1), 1).unwrap();
        assert!(!outbox.has_room());
        let Err((back, tag, TryTransmitError::Full)) = outbox.send_now(frame(2), 2) else {
            panic!("a second frame was taken with room for one");
        };
        assert_eq!((back, tag), (frame(2), 2));
    }

    #[test]
    fn paused_it_hands_nothing_over() {
        let mut outbox = Outbox::new(Mock::new(2), 2);
        outbox.push(frame(1), 1).unwrap();
        outbox.pause();
        outbox.flush().unwrap();
        assert!(!outbox.has_room());
        assert_eq!(outbox.handed(), 0);
        assert!(matches!(outbox.send_now(frame(2), 2), Err((_, 2, TryTransmitError::Full))));

        outbox.resume();
        outbox.flush().unwrap();
        assert_eq!(outbox.handed(), 1);
    }

    #[test]
    fn a_restart_waits_for_the_frames_handed_over() {
        let mut outbox = Outbox::new(Mock::new(2), 4);
        for n in 1..=3 {
            outbox.push(frame(n), n).unwrap();
        }
        outbox.flush().unwrap();
        let restart = outbox.begin_restart(1_000u32);
        // Paused: nothing more handed over meanwhile.
        outbox.flush().unwrap();
        assert!(!outbox.has_room());
        assert_eq!((outbox.handed(), outbox.waiting()), (2, 1));

        // Two handed over, not yet reported: not yet.
        let restart = outbox.try_restart(restart, &10, |_| unreachable!("restarted with frames handed over")).unwrap_err();
        outbox.channel_mut().send_one();
        let _ = events(&mut outbox);
        let restart = outbox.try_restart(restart, &20, |_| unreachable!("restarted with a frame handed over")).unwrap_err();
        outbox.channel_mut().send_one();
        let _ = events(&mut outbox);

        // All reported: the restart goes ahead, what it returns comes back, and the outbox resumes.
        assert_eq!(outbox.try_restart(restart, &30, |channel| channel.sent.len()), Ok(2));
        assert!(!outbox.is_paused());
        outbox.flush().unwrap();
        assert_eq!(outbox.handed(), 1);
    }

    #[test]
    fn a_restart_with_nothing_handed_over_goes_ahead_at_once() {
        let mut outbox = Outbox::<_, _, u8>::new(Mock::new(1), 1);
        let restart = outbox.begin_restart(Duration::from_millis(100));
        assert_eq!(outbox.try_restart(restart, &Duration::ZERO, |_| "restarted"), Ok("restarted"));
        assert!(!outbox.is_paused());
    }

    #[test]
    fn a_restart_goes_ahead_at_its_deadline_with_frames_still_handed_over() {
        let mut outbox = Outbox::new(Mock::new(1), 1);
        outbox.push(frame(1), 1).unwrap();
        outbox.flush().unwrap();
        let restart = outbox.begin_restart(100u32);
        let restart = outbox.try_restart(restart, &99, |_| unreachable!("restarted early")).unwrap_err();
        assert_eq!(*restart.by(), 100);
        // As a controller's stop does: the frame it had is reported failed, after the restart.
        let result: Result<(), MockError> = outbox
            .try_restart(restart, &100, |channel| {
                channel.finish_one(|_| Outcome::Failed(Failure::Unconfirmed));
                Err(MockError)
            })
            .unwrap();
        // The outbox resumes even when the restart fails: the caller has the error.
        assert_eq!(result, Err(MockError));
        assert!(!outbox.is_paused());
        assert_eq!(events(&mut outbox), [Event::Failed(frame(1), 1, Failure::Unconfirmed)]);
        assert!(outbox.is_idle());
    }

    #[test]
    fn a_channel_error_leaves_the_frame_first() {
        let mut outbox = Outbox::new(Mock::new(1), 2);
        outbox.push(frame(1), 1).unwrap();
        outbox.channel_mut().broken = true;
        assert_eq!(outbox.flush(), Err(MockError));
        assert_eq!(outbox.waiting(), 1);

        outbox.channel_mut().broken = false;
        outbox.flush().unwrap();
        assert_eq!(outbox.handed(), 1);
    }

    #[test]
    fn the_bus_state_passes_through_and_stray_reports_are_passed_over() {
        let mut outbox = Outbox::<_, _, u8>::new(Mock::new(1), 1);
        let channel = outbox.channel_mut();
        channel.reports.push_back(Reported::Transmitted { id: TransmitId(99), outcome: Outcome::Sent(5) });
        channel.reports.push_back(Reported::BusStateChanged(BusState::ErrorPassive));
        assert_eq!(events(&mut outbox), [Event::BusStateChanged(BusState::ErrorPassive)]);
        let channel = outbox.channel_mut();
        channel.reports.push_back(Reported::ErrorWarning(true));
        channel.reports.push_back(Reported::BusError(BusErrorKind::Acknowledgement));
        assert_eq!(events(&mut outbox), [Event::ErrorWarning(true), Event::BusError(BusErrorKind::Acknowledgement)]);
    }

    #[test]
    fn it_allocates_nothing_once_made() {
        let mut outbox = Outbox::new(Mock::new(2), 4);
        let (waiting, handed) = (outbox.waiting.capacity(), outbox.handed.capacity());
        for round in 0..10 {
            for n in 0..4 {
                outbox.push(frame(n), n).unwrap();
            }
            while !outbox.is_idle() {
                outbox.flush().unwrap();
                outbox.channel_mut().send_one();
                let _ = events(&mut outbox);
            }
            assert_eq!((outbox.waiting.capacity(), outbox.handed.capacity()), (waiting, handed), "round {round}");
        }
    }
}
