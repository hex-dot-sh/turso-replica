//! A connection both of whose sides are used at once: one thread reads it
//! while another writes it. A socket allows that by itself; with TLS both
//! go through one state, which is locked only to turn bytes into records
//! and back, never while the socket is read, and so a reader that waits for
//! the other side does not hold up the writer.

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Duration;

use rustls::{ClientConnection, Connection, ServerConfig, ServerConnection};

use super::replica::Trust;

pub(super) struct Wire {
    tcp: TcpStream,
    tls: Option<Tls>,
}

struct Tls {
    state: Mutex<Connection>,
    /// What was read from the socket and not yet given to `state`. Locked
    /// by the thread that reads, for as long as it does.
    got: Mutex<Vec<u8>>,
    /// Locked while records are made and written: they are numbered, so
    /// they go out in the order they were made in.
    out: Mutex<()>,
}

/// As much as is read from a socket, or made into records, at once.
const PART: usize = 32 << 10;

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(|e| e.into_inner())
}

fn bad(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

impl Wire {
    /// The writer's side of a connection it accepted.
    pub(super) fn accepted(tcp: TcpStream, tls: Option<&Arc<ServerConfig>>) -> io::Result<Wire> {
        let tls = match tls {
            None => None,
            Some(config) => Some(Tls {
                state: Mutex::new(ServerConnection::new(config.clone()).map_err(bad)?.into()),
                got: Mutex::default(),
                out: Mutex::default(),
            }),
        };
        Ok(Wire { tcp, tls })
    }

    /// The replica's side of a connection it made.
    pub(super) fn made(tcp: TcpStream, trust: Option<&Trust>) -> io::Result<Wire> {
        let tls = match trust {
            None => None,
            Some(trust) => {
                let state = ClientConnection::new(trust.config.clone(), trust.name.clone());
                let tls = Tls {
                    state: Mutex::new(state.map_err(bad)?.into()),
                    got: Mutex::default(),
                    out: Mutex::default(),
                };
                // The writer says nothing before it has this.
                tls.flush(&tcp)?;
                Some(tls)
            }
        };
        Ok(Wire { tcp, tls })
    }

    /// How long a read of the socket waits.
    pub(super) fn patience(&self, limit: Option<Duration>) -> io::Result<()> {
        self.tcp.set_read_timeout(limit)
    }

    /// Nothing more is written; what was arrives.
    pub(super) fn written(&self) {
        let _ = self.tcp.shutdown(Shutdown::Write);
    }

    pub(super) fn end(&self) {
        let _ = self.tcp.shutdown(Shutdown::Both);
    }
}

impl Tls {
    /// Sends the records that wait, those of a handshake among them.
    fn flush(&self, tcp: &TcpStream) -> io::Result<()> {
        let mut records = Vec::new();
        {
            let mut state = lock(&self.state);
            while state.wants_write() {
                state.write_tls(&mut records)?;
            }
        }
        let mut tcp = tcp;
        tcp.write_all(&records)
    }

    fn read(&self, tcp: &TcpStream, into: &mut [u8]) -> io::Result<usize> {
        let mut got = lock(&self.got);
        loop {
            let shaking = {
                let mut state = lock(&self.state);
                match state.reader().read(into) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    done => return done,
                }
                let shaking = state.is_handshaking();
                if !got.is_empty() {
                    let mut rest = got.as_slice();
                    let taken = state.read_tls(&mut rest)?;
                    got.drain(..taken);
                    let done = state.process_new_packets().map_err(bad);
                    if done.is_err() {
                        // The alert that says why, if it can still go.
                        drop(state);
                        let _ = self.flush(tcp);
                    }
                    done?;
                    Some(shaking)
                } else {
                    None
                }
            };
            match shaking {
                // An answer of the handshake is waited for by the other
                // side. After it nothing is urgent, and a thread that is
                // writing sends what there is.
                Some(true) => {
                    let _out = lock(&self.out);
                    self.flush(tcp)?;
                }
                Some(false) => match self.out.try_lock() {
                    Ok(_out) => self.flush(tcp)?,
                    Err(TryLockError::Poisoned(_) | TryLockError::WouldBlock) => {}
                },
                None => {
                    let mut part = vec![0u8; PART];
                    let mut from = tcp;
                    match from.read(&mut part)? {
                        0 => return Ok(0),
                        n => got.extend_from_slice(&part[..n]),
                    }
                }
            }
        }
    }

    fn write(&self, tcp: &TcpStream, bytes: &[u8]) -> io::Result<()> {
        let _out = lock(&self.out);
        for part in bytes.chunks(PART) {
            let mut rest = part;
            while !rest.is_empty() {
                let taken = lock(&self.state).writer().write(rest)?;
                rest = &rest[taken..];
                self.flush(tcp)?;
                if taken == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
            }
        }
        Ok(())
    }
}

impl Read for &Wire {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        match &self.tls {
            Some(tls) => tls.read(&self.tcp, into),
            None => (&self.tcp).read(into),
        }
    }
}

impl Write for &Wire {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match &self.tls {
            Some(tls) => tls.write(&self.tcp, bytes).map(|()| bytes.len()),
            None => (&self.tcp).write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
