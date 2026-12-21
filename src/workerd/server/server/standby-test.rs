// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

use futures::FutureExt;

use super::MAX_LINE;
use super::Standby;
use super::read_activate;

#[test]
fn only_the_activate_line_activates() {
    assert_eq!(read_activate(&b"{\"event\":\"activate\"}\n"[..]), Ok(()));
    let long = [b' '; MAX_LINE + 2];
    for refused in [
        &b""[..],
        // Cut short: the supervisor died while it wrote.
        b"{\"event\":\"activate\"}",
        b"\n",
        b"activate\n",
        b"{\"event\":\"activated\"}\n",
        b"{\"event\":\"listen\"}\n{\"event\":\"activate\"}\n",
        &long,
    ] {
        assert!(read_activate(refused).is_err(), "{refused:?}");
    }
}

/// A reader whose first reads find nothing yet, as a non-blocking descriptor does.
struct NotYet<'a> {
    misses: usize,
    rest: &'a [u8],
}

impl std::io::Read for NotYet<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.misses > 0 {
            self.misses -= 1;
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        self.rest.read(buf)
    }
}

#[test]
fn a_read_that_would_block_waits() {
    let reader = NotYet {
        misses: 3,
        rest: b"{\"event\":\"activate\"}\n",
    };
    assert_eq!(read_activate(reader), Ok(()));
}

#[test]
fn requests_wait_for_the_activation() {
    let standby = Standby::default();
    let mut waiting = standby.active();
    assert!(standby.is_waiting());
    assert!((&mut waiting).now_or_never().is_none());
    standby.set_active();
    assert!(!standby.is_waiting());
    assert!(matches!(waiting.now_or_never(), Some(Ok(()))));
    assert!(matches!(standby.active().now_or_never(), Some(Ok(()))));
    // The drain that ends an active server fails nobody.
    standby.close();
    assert!(matches!(standby.active().now_or_never(), Some(Ok(()))));
}

#[test]
fn requests_fail_when_the_server_stops_first() {
    let standby = Standby::default();
    let waiting = standby.active();
    standby.close();
    // An overload, which the client is answered: a disconnection would close its connection.
    let Some(Err(error)) = waiting.now_or_never() else {
        panic!("a waiting request outlived the stop");
    };
    assert_eq!(error.exception_type(), cxx::KjExceptionType::Overloaded);
    assert!(matches!(standby.active().now_or_never(), Some(Err(_))));
    assert!(standby.is_waiting());
}
