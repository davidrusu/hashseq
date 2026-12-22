//! The way to other modules, borrowed from the plugin that hosts the hub.
//!
//! The Logos SDK for Rust calls `lp_*`, the C interface of logos-protocol, and expects the module
//! it is linked into to bring it along. The hub does not: the plugin does, and the tokens to call
//! with are in the plugin's copy. So the functions are here, and each hands on to the plugin's.

use std::ffi::{CStr, c_char, c_int, c_void};
use std::ptr::{null, null_mut};
use std::sync::OnceLock;

static PLUGIN: OnceLock<Protocol> = OnceLock::new();

/// `LP_ERR_INVALID_ARG`: what a call without a plugin gets.
const NONE: c_int = -1;

type OnResult = extern "C" fn(c_int, *const c_char, *mut c_void);
type OnEvent = extern "C" fn(*const c_char, *const c_char, *mut c_void);
type OnStatus = Option<extern "C" fn(c_int, u64, *const c_char, *mut c_void)>;

macro_rules! protocol {
    ($($name:ident($($a:ident: $t:ty),*) -> $r:ty, or $none:expr;)*) => {
        /// The plugin's functions, in this order (`nool_backend.cpp` has the same).
        #[repr(C)]
        #[derive(Clone, Copy)]
        pub struct Protocol { $($name: unsafe extern "C" fn($($t),*) -> $r),* }

        $(#[unsafe(no_mangle)]
        unsafe extern "C" fn $name($($a: $t),*) -> $r {
            match PLUGIN.get() {
                // SAFETY: the same function with the same arguments, one image further on.
                Some(p) => unsafe { (p.$name)($($a),*) },
                None => $none,
            }
        })*
    };
}

protocol! {
    lp_protocol_version() -> *const c_char, or c"0.0.0".as_ptr();
    lp_protocol_abi_major() -> c_int, or 0;
    lp_string_free(s: *mut c_char) -> (), or ();
    lp_grant_host_services(services: *const c_char) -> c_int, or NONE;
    lp_client_create(target: *const c_char, origin: *const c_char, transport: *const c_char, capability: *const c_char) -> *mut c_void, or null_mut();
    lp_client_destroy(client: *mut c_void) -> (), or ();
    lp_invoke(client: *mut c_void, method: *const c_char, args: *const c_char, timeout: c_int, result: *mut *mut c_char, error: *mut *mut c_char) -> c_int, or NONE;
    lp_invoke_async(client: *mut c_void, method: *const c_char, args: *const c_char, timeout: c_int, done: OnResult, data: *mut c_void) -> c_int, or NONE;
    lp_token_save(module: *const c_char, token: *const c_char) -> c_int, or NONE;
    lp_subscribe(client: *mut c_void, event: *const c_char, on: OnEvent, data: *mut c_void) -> *mut c_void, or null_mut();
    lp_unsubscribe(subscription: *mut c_void) -> (), or ();
    lp_client_set_subscription_status_cb(client: *mut c_void, on: OnStatus, data: *mut c_void) -> c_int, or NONE;
    lp_client_set_subscription_options(client: *mut c_void, options: *const c_char) -> c_int, or NONE;
    lp_client_subscription_generation(client: *mut c_void) -> u64, or 0;
    lp_client_rearm_subscriptions(client: *mut c_void) -> c_int, or NONE;
}

/// Takes the functions from the plugin at `path`, which is loaded already, and calls others by the
/// name it goes by. Once is enough: again changes nothing.
pub fn borrow(path: &str) -> Result<(), String> {
    type Lend = unsafe extern "C" fn(*mut *const c_char) -> *const Protocol;
    if PLUGIN.get().is_some() {
        return Ok(());
    }
    let bad = |e: libloading::Error| format!("the way to other modules: {e}");
    let mut origin = null();
    // SAFETY: Nool's own plugin, whose function has this signature and returns a table and a name
    // that last as long as it is loaded, which is for good: the handle is never closed.
    let origin = unsafe {
        let plugin = Box::leak(Box::new(libloading::Library::new(path).map_err(bad)?));
        let table = plugin.get::<Lend>(b"nool_protocol\0").map_err(bad)?(&mut origin);
        if table.is_null() || origin.is_null() {
            return Err("the plugin lends no way to other modules".into());
        }
        let _ = PLUGIN.set(*table);
        CStr::from_ptr(origin).to_str().map_err(|e| e.to_string())?
    };
    logos_rust_sdk::set_module_origin(origin);
    Ok(())
}
