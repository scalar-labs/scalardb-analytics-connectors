//! Handles crossing to Java, and the text the entry points pass to the C API.
//!
//! A C API handle crosses to Java as a `long` holding its pointer. The Java
//! object that owns it passes it back only while the handle is open and no
//! close of it is running: "Units and concurrency" in the connector contract
//! lets a Data Source be called from several threads at once, while the C API
//! frees a handle in its close function and requires that nothing else uses it
//! then. The Java side therefore runs every call on a handle under the shared
//! side of a read-write lock and the close under its exclusive side (the
//! package-private `NativeHandle`), and never passes a closed handle.

use std::{
    ffi::{CString, c_char},
    mem::ManuallyDrop,
};

use jni::{
    Env,
    objects::{JByteArray, JString},
    sys::{jbyte, jlong},
};
use zeroize::Zeroizing;

use crate::failure::Failure;

/// Converts a handle to the `long` that Java holds.
pub(crate) fn to_java<T>(handle: *mut T) -> jlong {
    handle as jlong
}

/// Converts the `long` that Java holds back to the handle it was made from.
pub(crate) fn from_java<T>(handle: jlong) -> *mut T {
    handle as *mut T
}

/// Converts a Java string argument to C input text; `name` names it in the
/// error for text the C API cannot receive.
pub(crate) fn text(env: &Env<'_>, text: &JString<'_>, name: &str) -> Result<CString, Failure> {
    CString::new(text.try_to_string(env)?)
        .map_err(|_| Failure::InvalidRequest(format!("{name} contains U+0000")))
}

/// Input text that may be a secret, such as a connection option value: it is
/// erased when dropped, and never appears in an error.
///
/// Java passes it as UTF-8 bytes, which Java erases after the call, rather than
/// as a `String`: converting a `String` makes copies this library cannot erase.
pub(crate) struct SecretText(Zeroizing<Vec<jbyte>>);

impl SecretText {
    /// Copies the bytes of a Java byte array and adds a NUL terminator; `name`
    /// names the text in the error for one that contains U+0000.
    pub(crate) fn read(env: &Env<'_>, bytes: &JByteArray<'_>, name: &str) -> Result<Self, Failure> {
        let length = bytes.len(env)?;
        // Sized for the terminator up front, so that no reallocation leaves an
        // unerased copy behind.
        let mut text = Zeroizing::new(vec![0; length + 1]);
        bytes.get_region(env, 0, &mut text[..length])?;
        if text[..length].contains(&0) {
            return Err(Failure::InvalidRequest(format!("{name} contains U+0000")));
        }
        Ok(Self(text))
    }

    /// Returns the NUL-terminated text, valid while `self` lives.
    pub(crate) fn as_ptr(&self) -> *const c_char {
        self.0.as_ptr().cast()
    }
}

/// A C result or handle that this library owns, freed once when dropped
/// unless it is handed over to Java first.
///
/// It owns what a C API call returned from the moment the call returns, so
/// every path afterwards (success, failure, a Java exception, or a panic)
/// frees it exactly once.
pub(crate) struct Owned<T> {
    root: *mut T,
    free: unsafe extern "C" fn(*mut T),
}

impl<T> Owned<T> {
    /// Takes a result or handle the C API returned, or null, which needs no
    /// free, with the C API function that frees it.
    pub(crate) fn new(root: *mut T, free: unsafe extern "C" fn(*mut T)) -> Self {
        Self { root, free }
    }

    /// Returns the root; `what` names it in the error for a null one.
    pub(crate) fn get(&self, what: &str) -> Result<&T, Failure> {
        // SAFETY: a non-null root is live until `self` frees it.
        unsafe { self.root.as_ref() }.ok_or_else(|| Failure::Unexpected(format!("no {what}")))
    }

    /// Returns the pointer, which stays live while `self` does.
    pub(crate) fn as_ptr(&self) -> *mut T {
        self.root
    }

    /// Hands the pointer over to a new owner, which frees it instead.
    pub(crate) fn into_raw(self) -> *mut T {
        ManuallyDrop::new(self).root
    }
}

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        // SAFETY: the root, or null, came from the C API with this free
        // function, and is freed only here.
        unsafe { (self.free)(self.root) }
    }
}
