//! The C interface of nool_chain (`basecamp/chain/src/service.rs`), made safe: text in, text out.

use std::ffi::{CStr, CString, c_char, c_void};

type Start = unsafe extern "C" fn(*const c_char) -> *mut c_void;
type Ask = unsafe extern "C" fn(*const c_void, *const c_char) -> *mut c_char;
type Free = unsafe extern "C" fn(*mut c_char);
type Stop = unsafe extern "C" fn(*mut c_void);

/// A running service, stopped when dropped.
pub struct Service {
    it: *mut c_void,
    ask: Ask,
    free: Free,
    stop: Stop,
}

// SAFETY: a service is used by its own threads too, behind its own locks.
unsafe impl Send for Service {}

impl Drop for Service {
    fn drop(&mut self) {
        // SAFETY: from `nool_chain_start`, and stopped here only.
        unsafe { (self.stop)(self.it) }
    }
}

fn text(s: &str) -> Result<CString, String> {
    CString::new(s).map_err(|_| "a NUL in a call to the chain library".into())
}

impl Service {
    /// `library` is trusted: opening one runs its code.
    pub fn start(library: &str, config: &str) -> Result<Self, String> {
        let bad = |e: libloading::Error| format!("the chain library: {e}");
        let config = text(config)?;
        // SAFETY: Nool's own library, whose functions have these signatures. It is never unloaded:
        // its threads may still be on their way out when a service has stopped.
        let (it, ask, free, stop) = unsafe {
            let lib = Box::leak(Box::new(libloading::Library::new(library).map_err(bad)?));
            let start = lib.get::<Start>(b"nool_chain_start\0").map_err(bad)?;
            let ask = *lib.get::<Ask>(b"nool_chain_call\0").map_err(bad)?;
            let free = *lib.get::<Free>(b"nool_chain_free\0").map_err(bad)?;
            let stop = *lib.get::<Stop>(b"nool_chain_stop\0").map_err(bad)?;
            (start(config.as_ptr()), ask, free, stop)
        };
        if it.is_null() {
            return Err("the chain library did not start".into());
        }
        Ok(Service { it, ask, free, stop })
    }

    pub fn call(&self, q: &str) -> Result<String, String> {
        let q = text(q)?;
        // SAFETY: the service runs until dropped; an answer is NUL-terminated, and given back once.
        unsafe {
            let a = (self.ask)(self.it, q.as_ptr());
            if a.is_null() {
                return Err("the chain library gave no answer".into());
            }
            let answer = CStr::from_ptr(a).to_string_lossy().into_owned();
            (self.free)(a);
            Ok(answer)
        }
    }
}
