//! The functions of libpq that [`Link`](crate::Link) calls, from `libpq-fe.h`: its ABI is the same since PostgreSQL 7

use std::ffi::{c_char, c_int, c_uint, c_void};

/// A connection
#[repr(C)]
pub(crate) struct PGconn {
    _opaque: [u8; 0],
}

/// A result
#[repr(C)]
pub(crate) struct PGresult {
    _opaque: [u8; 0],
}

/// `ConnStatusType`: the others are of a connection that isn't made yet
pub(crate) const CONNECTION_BAD: c_int = 1;
pub(crate) const CONNECTION_OK: c_int = 0;

/// `PostgresPollingStatusType`
pub(crate) const PGRES_POLLING_FAILED: c_int = 0;
pub(crate) const PGRES_POLLING_WRITING: c_int = 2;
pub(crate) const PGRES_POLLING_OK: c_int = 3;

/// An option of a connection, from `PQconninfo`: an array of them ends with a null keyword
#[repr(C)]
pub(crate) struct PQconninfoOption {
    pub(crate) keyword: *mut c_char,
    envvar: *mut c_char,
    compiled: *mut c_char,
    pub(crate) val: *mut c_char,
    label: *mut c_char,
    dispchar: *mut c_char,
    dispsize: c_int,
}

/// `PQnoticeProcessor`
pub(crate) type NoticeProcessor = unsafe extern "C" fn(arg: *mut c_void, message: *const c_char);

unsafe extern "C" {
    pub(crate) fn PQconnectdbParams(
        keywords: *const *const c_char,
        values: *const *const c_char,
        expand_dbname: c_int,
    ) -> *mut PGconn;
    pub(crate) fn PQconnectStartParams(
        keywords: *const *const c_char,
        values: *const *const c_char,
        expand_dbname: c_int,
    ) -> *mut PGconn;
    pub(crate) fn PQconnectPoll(conn: *mut PGconn) -> c_int;
    pub(crate) fn PQstatus(conn: *const PGconn) -> c_int;
    pub(crate) fn PQerrorMessage(conn: *const PGconn) -> *const c_char;
    pub(crate) fn PQsocket(conn: *const PGconn) -> c_int;
    pub(crate) fn PQsetnonblocking(conn: *mut PGconn, arg: c_int) -> c_int;
    pub(crate) fn PQsetNoticeProcessor(
        conn: *mut PGconn,
        processor: Option<NoticeProcessor>,
        arg: *mut c_void,
    ) -> Option<NoticeProcessor>;
    pub(crate) fn PQfinish(conn: *mut PGconn);
    pub(crate) fn PQconninfo(conn: *mut PGconn) -> *mut PQconninfoOption;
    pub(crate) fn PQconninfoFree(options: *mut PQconninfoOption);

    pub(crate) fn PQexec(conn: *mut PGconn, query: *const c_char) -> *mut PGresult;
    pub(crate) fn PQsendQuery(conn: *mut PGconn, query: *const c_char) -> c_int;
    pub(crate) fn PQflush(conn: *mut PGconn) -> c_int;
    pub(crate) fn PQconsumeInput(conn: *mut PGconn) -> c_int;
    pub(crate) fn PQisBusy(conn: *mut PGconn) -> c_int;
    pub(crate) fn PQgetResult(conn: *mut PGconn) -> *mut PGresult;
    pub(crate) fn PQputCopyData(conn: *mut PGconn, buffer: *const c_char, nbytes: c_int) -> c_int;
    pub(crate) fn PQputCopyEnd(conn: *mut PGconn, errormsg: *const c_char) -> c_int;

    pub(crate) fn PQresultStatus(result: *const PGresult) -> c_int;
    pub(crate) fn PQresultErrorMessage(result: *const PGresult) -> *const c_char;
    pub(crate) fn PQntuples(result: *const PGresult) -> c_int;
    pub(crate) fn PQnfields(result: *const PGresult) -> c_int;
    pub(crate) fn PQfname(result: *const PGresult, field: c_int) -> *const c_char;
    pub(crate) fn PQftype(result: *const PGresult, field: c_int) -> c_uint;
    pub(crate) fn PQgetvalue(result: *const PGresult, row: c_int, field: c_int) -> *const c_char;
    pub(crate) fn PQgetlength(result: *const PGresult, row: c_int, field: c_int) -> c_int;
    pub(crate) fn PQgetisnull(result: *const PGresult, row: c_int, field: c_int) -> c_int;
    pub(crate) fn PQclear(result: *mut PGresult);
}
