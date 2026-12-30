use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU32, Ordering};

/// an address for a listener that opens later, or again. its port is below those that the system hands out by
/// itself, so no other test gets it meanwhile
pub fn free_addr() -> String {
    loop {
        let addr = free_port().local_addr().unwrap();
        // a process that another test starts just then has a copy of the listener until its exec
        if TcpStream::connect(addr).is_err() {
            return addr.to_string();
        }
    }
}

/// the same, held
pub fn free_port() -> TcpListener {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    // clear of the lanes of the scenarios too, from 17000 on. each process begins somewhere else
    let first = std::process::id() % 100 * 100;
    loop {
        let port = 20_000 + (first + NEXT.fetch_add(1, Ordering::Relaxed)) % 10_000;
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port as u16)) {
            return listener;
        }
    }
}
