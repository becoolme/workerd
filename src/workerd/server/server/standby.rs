// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! `--do-standby`: a server that starts, listens and serves stateless requests without touching
//! its on-disk Durable Object storage, until the supervisor on `--control-fd` says that nothing
//! else uses it.
//!
//! A supervisor replaces a process that owns a directory of SQLite databases by starting the next
//! one in standby, ending the old one, and then writing `{"event":"activate"}` to the control
//! channel. The server opens the storage, schedules the stored alarms, and answers
//! `{"event":"activated"}`. A request for a Durable Object that arrives before waits.
//!
//! Only that line activates. The channel closing, or anything else on it, ends the server: it
//! cannot know that the storage is free.

use std::fs::File;
use std::io::Read;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use tokio::sync::oneshot;
use tokio::sync::watch;

use crate::Result;

/// What the server answers once the storage is open.
pub const ACTIVATED: &str = "{\"event\":\"activated\"}\n";

/// A line longer than this is not the supervisor's.
const MAX_LINE: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// The storage belongs to another process.
    Standby,
    /// The storage is this process's, and open.
    Active,
    /// The server stopped before it was activated, and never opens the storage.
    Closed,
}

/// Whether the server's on-disk Durable Object storage is open yet.
pub struct Standby(watch::Sender<Phase>);

impl Default for Standby {
    fn default() -> Self {
        Self(watch::Sender::new(Phase::Standby))
    }
}

impl Standby {
    /// Whether namespaces are still to leave their storage alone.
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        *self.0.borrow() != Phase::Active
    }

    /// Lets the waiting requests go on. Every namespace's storage is open.
    pub fn set_active(&self) {
        self.0.send_replace(Phase::Active);
    }

    /// Fails the waiting requests, and those to come: the server is stopping.
    pub fn close(&self) {
        self.0.send_if_modified(|phase| {
            let waiting = *phase == Phase::Standby;
            if waiting {
                *phase = Phase::Closed;
            }
            waiting
        });
    }

    /// Resolves once the storage is open; an error if the server stops first. Borrows nothing, so
    /// that a waiting request keeps no namespace alive.
    pub fn active(&self) -> LocalBoxFuture<'static, Result<()>> {
        let mut phase = self.0.subscribe();
        async move {
            let end = phase
                .wait_for(|phase| *phase != Phase::Standby)
                .await
                .map(|phase| *phase);
            match end {
                Ok(Phase::Active) => Ok(()),
                // Not `disconnected`: that says the client went away, and the HTTP server then
                // closes the connection without an answer.
                _ => Err(kj::overloaded!(
                    "the server stopped before its Durable Object storage was activated"
                )),
            }
        }
        .boxed_local()
    }
}

/// Reads one line of `control`, and fails unless it is `{"event":"activate"}`.
fn read_activate(mut control: impl Read) -> std::result::Result<(), String> {
    let mut line = Vec::new();
    let mut byte = [0];
    loop {
        match control.read(&mut byte) {
            Ok(0) => return Err("the control channel closed".to_owned()),
            Ok(_) if byte[0] == b'\n' => break,
            Ok(_) if line.len() == MAX_LINE => return Err("the line is too long".to_owned()),
            Ok(_) => line.push(byte[0]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            // The descriptor may be shared with a non-blocking end; wait rather than give up.
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    let message: serde_json::Value =
        serde_json::from_slice(&line).map_err(|e| format!("not JSON: {e}"))?;
    match message.get("event").and_then(serde_json::Value::as_str) {
        Some("activate") => Ok(()),
        _ => Err("unexpected message".to_owned()),
    }
}

/// Resolves when the supervisor activates the server; an error if it never will.
///
/// The read blocks a thread of its own, which the process's exit ends: one of the runtime's
/// blocking threads would hold up the runtime's shutdown for as long as nothing is written.
pub fn activation(control: File) -> Result<LocalBoxFuture<'static, Result<()>>> {
    let (done, activated) = oneshot::channel();
    std::thread::Builder::new()
        .name("do-standby".to_owned())
        .spawn(move || {
            // Nobody listens any more if the server stopped meanwhile.
            let _ = done.send(read_activate(control));
        })
        .map_err(|e| kj::failed!("--do-standby: {e}"))?;
    Ok(async move {
        activated
            .await
            .unwrap_or_else(|_| Err("the reader thread ended".to_owned()))
            .map_err(|e| kj::failed!("--do-standby: not activated: {e}"))
    }
    .boxed_local())
}

#[cfg(test)]
#[path = "standby-test.rs"]
mod tests;
