//! The GSSAPI of MIT Kerberos, for KerberosAuth: the keys of the service, and the check of a client's token. Without
//! the feature `gssapi`, a [`Credential`] can't be made: the configuration of KerberosAuth fails.

/// What the token of a client gave
#[derive(Debug)]
pub(crate) struct Accepted {
    /// The client's principal, `alice@EXAMPLE.COM`, or why the token is refused
    pub name: Result<String, String>,
    /// For the client: the server's half of mutual authentication, or an error of Kerberos
    pub token: Vec<u8>,
}

#[cfg(feature = "gssapi")]
pub(crate) use mit::Credential;

#[cfg(not(feature = "gssapi"))]
pub(crate) use stub::Credential;

#[cfg(not(feature = "gssapi"))]
mod stub {
    use std::path::Path;

    use super::Accepted;

    /// The keys of the service: none without the feature `gssapi`
    #[derive(Debug)]
    pub(crate) enum Credential {}

    impl Credential {
        pub(crate) fn new(_keytab: Option<&Path>, _principal: Option<&str>) -> Result<Self, String> {
            Err("nodenative-http is built without the feature gssapi, the GSSAPI of MIT Kerberos".into())
        }

        pub(crate) fn accept(&self, _token: &[u8]) -> Accepted {
            match *self {}
        }
    }
}

#[cfg(feature = "gssapi")]
mod mit {
    use std::ffi::{CString, c_char, c_int, c_void};
    use std::path::Path;
    use std::ptr;

    use super::Accepted;

    /// `gss_buffer_desc`: the same layout in the `#pragma pack(2)` of macOS on x86-64, two words
    #[repr(C)]
    struct Buffer {
        length: usize,
        value: *mut c_void,
    }

    impl Buffer {
        const EMPTY: Self = Self { length: 0, value: ptr::null_mut() };

        fn of(bytes: &[u8]) -> Self {
            Self { length: bytes.len(), value: bytes.as_ptr().cast_mut().cast() }
        }

        /// Its bytes; empty when its value is null
        ///
        /// # Safety
        /// The buffer is one that GSSAPI filled, not released yet.
        unsafe fn bytes(&self) -> Vec<u8> {
            if self.value.is_null() {
                return Vec::new();
            }
            // SAFETY: GSSAPI gave `length` bytes at `value`, which live until the buffer is released
            unsafe { std::slice::from_raw_parts(self.value.cast::<u8>(), self.length) }.to_vec()
        }
    }

    /// `gss_key_value_element_desc` (`gssapi_ext.h`, outside the `#pragma pack`)
    #[repr(C)]
    struct KeyValue {
        key: *const c_char,
        value: *const c_char,
    }

    /// `gss_key_value_set_desc`
    #[repr(C)]
    struct KeyValueSet {
        count: u32,
        elements: *const KeyValue,
    }

    /// `gss_name_t`, `gss_cred_id_t`, `gss_ctx_id_t` and `gss_OID`: pointers that only GSSAPI reads
    type Handle = *mut c_void;

    const GSS_C_INDEFINITE: u32 = u32::MAX;
    const GSS_C_ACCEPT: c_int = 2;
    const GSS_C_GSS_CODE: c_int = 1;
    const GSS_C_MECH_CODE: c_int = 2;
    const GSS_C_ANON_FLAG: u32 = 64;
    const GSS_S_COMPLETE: u32 = 0;
    const GSS_S_CONTINUE_NEEDED: u32 = 1;

    /// The calling and routine errors of a major status: `GSS_ERROR()`
    fn is_error(major: u32) -> bool {
        major & 0xffff_0000 != 0
    }

    // The functions of MIT's gssapi.h, gssapi_ext.h and gssapi_krb5.h
    unsafe extern "C" {
        static GSS_KRB5_NT_PRINCIPAL_NAME: Handle;

        fn gss_import_name(minor: *mut u32, text: *const Buffer, name_type: Handle, name: *mut Handle)
        -> u32;
        fn gss_acquire_cred_from(
            minor: *mut u32,
            name: Handle,
            time: u32,
            mechanisms: Handle,
            usage: c_int,
            store: *const KeyValueSet,
            credential: *mut Handle,
            actual_mechanisms: *mut Handle,
            actual_time: *mut u32,
        ) -> u32;
        fn gss_accept_sec_context(
            minor: *mut u32,
            context: *mut Handle,
            credential: Handle,
            input: *const Buffer,
            bindings: Handle,
            source: *mut Handle,
            mechanism: *mut Handle,
            output: *mut Buffer,
            flags: *mut u32,
            time: *mut u32,
            delegated: *mut Handle,
        ) -> u32;
        fn gss_display_name(
            minor: *mut u32,
            name: Handle,
            output: *mut Buffer,
            name_type: *mut Handle,
        ) -> u32;
        fn gss_display_status(
            minor: *mut u32,
            code: u32,
            code_type: c_int,
            mechanism: Handle,
            more: *mut u32,
            output: *mut Buffer,
        ) -> u32;
        fn gss_release_buffer(minor: *mut u32, buffer: *mut Buffer) -> u32;
        fn gss_release_name(minor: *mut u32, name: *mut Handle) -> u32;
        fn gss_release_cred(minor: *mut u32, credential: *mut Handle) -> u32;
        fn gss_delete_sec_context(minor: *mut u32, context: *mut Handle, output: *mut Buffer) -> u32;
    }

    /// The text of a status of GSSAPI: its major code, then the minor one of Kerberos
    fn status_text(major: u32, minor: u32) -> String {
        let mut text = String::new();
        for (code, code_type) in [(major, GSS_C_GSS_CODE), (minor, GSS_C_MECH_CODE)] {
            if code == 0 {
                continue;
            }
            let mut more = 0;
            loop {
                let (mut status, mut message) = (0, Buffer::EMPTY);
                // SAFETY: the pointers are those of locals; `message` is released below
                let displayed = unsafe {
                    gss_display_status(&mut status, code, code_type, ptr::null_mut(), &mut more, &mut message)
                };
                if displayed != GSS_S_COMPLETE {
                    break;
                }
                if !text.is_empty() {
                    text.push_str(": ");
                }
                // SAFETY: GSSAPI filled `message`; it is released once read
                text.push_str(&String::from_utf8_lossy(&unsafe { message.bytes() }));
                // SAFETY: a buffer of GSSAPI, released once
                unsafe { gss_release_buffer(&mut status, &mut message) };
                if more == 0 {
                    break;
                }
            }
        }
        text
    }

    /// A name of GSSAPI, released when dropped
    struct Name(Handle);

    impl Name {
        /// A principal of Kerberos: `HTTP/web.example.com@EXAMPLE.COM`
        fn principal(text: &str) -> Result<Self, String> {
            let (mut minor, mut name) = (0, ptr::null_mut());
            // SAFETY: GSSAPI copies the text, which lives for the call; the type is a static of MIT
            let major = unsafe {
                gss_import_name(
                    &mut minor,
                    &Buffer::of(text.as_bytes()),
                    GSS_KRB5_NT_PRINCIPAL_NAME,
                    &mut name,
                )
            };
            match is_error(major) {
                true => Err(format!("principal {text}: {}", status_text(major, minor))),
                false => Ok(Self(name)),
            }
        }

        /// Its text
        fn text(&self) -> Result<String, String> {
            let (mut minor, mut output) = (0, Buffer::EMPTY);
            // SAFETY: a name of GSSAPI; `output` is released below
            let major = unsafe { gss_display_name(&mut minor, self.0, &mut output, ptr::null_mut()) };
            if is_error(major) {
                return Err(status_text(major, minor));
            }
            // SAFETY: GSSAPI filled `output`; it is released once read
            let text = String::from_utf8_lossy(&unsafe { output.bytes() }).into_owned();
            // SAFETY: a buffer of GSSAPI, released once
            unsafe { gss_release_buffer(&mut minor, &mut output) };
            Ok(text)
        }
    }

    impl Drop for Name {
        fn drop(&mut self) {
            let mut minor = 0;
            // SAFETY: a name of GSSAPI or null, released once
            unsafe { gss_release_name(&mut minor, &mut self.0) };
        }
    }

    /// The keys of the service, from a keytab: the threads of the server use it at once
    #[derive(Debug)]
    pub(crate) struct Credential(Handle);

    // SAFETY: MIT's GSSAPI is thread safe: gss_accept_sec_context reads the credential, and locks what it changes (the
    // replay cache). C++ shares one credential between the threads of its pool too.
    unsafe impl Send for Credential {}
    // SAFETY: as Send
    unsafe impl Sync for Credential {}

    impl Credential {
        /// The keys of `principal` (any of the keytab without it) in `keytab` (Kerberos' default without it,
        /// `KRB5_KTNAME`)
        pub(crate) fn new(keytab: Option<&Path>, principal: Option<&str>) -> Result<Self, String> {
            let name = principal.map(Name::principal).transpose()?;
            let where_ =
                keytab.map_or_else(|| "the default keytab".to_owned(), |keytab| keytab.display().to_string());
            let keytab = keytab
                .map(|keytab| CString::new(keytab.as_os_str().as_encoded_bytes()))
                .transpose()
                .map_err(|_| format!("{where_}: a path with a NUL"))?;
            let element =
                keytab.as_ref().map(|keytab| KeyValue { key: c"keytab".as_ptr(), value: keytab.as_ptr() });
            let store = element.as_ref().map(|element| KeyValueSet { count: 1, elements: element });
            let (mut minor, mut credential) = (0, ptr::null_mut());
            // SAFETY: the name, the store and the texts it points to live for the call; a null store is Kerberos'
            // default. The credential is released when dropped.
            let major = unsafe {
                gss_acquire_cred_from(
                    &mut minor,
                    name.as_ref().map_or(ptr::null_mut(), |name| name.0),
                    GSS_C_INDEFINITE,
                    ptr::null_mut(),
                    GSS_C_ACCEPT,
                    store.as_ref().map_or(ptr::null(), ptr::from_ref),
                    &mut credential,
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            };
            let credential = Self(credential);
            match is_error(major) {
                true => Err(format!("no key of the service in {where_}: {}", status_text(major, minor))),
                false => Ok(credential),
            }
        }

        /// One token of the client, a whole exchange of SPNEGO: with Kerberos the client needs one round trip. It reads
        /// the keytab and the replay cache, files: not on a thread that serves requests.
        pub(crate) fn accept(&self, token: &[u8]) -> Accepted {
            let (mut minor, mut context, mut client) = (0, ptr::null_mut(), ptr::null_mut());
            let (mut output, mut flags) = (Buffer::EMPTY, 0);
            // SAFETY: the credential lives for the call, the token too; the context, the client's name and the
            // output are released below
            let major = unsafe {
                gss_accept_sec_context(
                    &mut minor,
                    &mut context,
                    self.0,
                    &Buffer::of(token),
                    ptr::null_mut(),
                    &mut client,
                    ptr::null_mut(),
                    &mut output,
                    &mut flags,
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            };
            let client = Name(client);
            // SAFETY: GSSAPI filled `output`; it is released once read
            let token = unsafe { output.bytes() };
            let mut ignored = 0;
            // SAFETY: a buffer and a context of GSSAPI, or null, released once
            unsafe {
                gss_release_buffer(&mut ignored, &mut output);
                gss_delete_sec_context(&mut ignored, &mut context, ptr::null_mut());
            }
            let name = match major {
                GSS_S_COMPLETE if flags & GSS_C_ANON_FLAG != 0 => Err("an anonymous client".to_owned()),
                GSS_S_COMPLETE => client.text(),
                GSS_S_CONTINUE_NEEDED => {
                    Err("the client's mechanism needs more than one round trip".to_owned())
                }
                _ => Err(status_text(major, minor)),
            };
            Accepted { name, token }
        }
    }

    impl Drop for Credential {
        fn drop(&mut self) {
            let mut minor = 0;
            // SAFETY: a credential of GSSAPI or null, released once
            unsafe { gss_release_cred(&mut minor, &mut self.0) };
        }
    }
}
