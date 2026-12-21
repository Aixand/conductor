//! Read-only checks on retained handles. Tightening a permissive ACL during
//! admission cannot establish that the saved executable was trustworthy.
#![allow(unsafe_code)]

use std::fs::File;
use std::io;
use std::os::windows::{ffi::OsStrExt, fs::OpenOptionsExt, io::AsRawHandle};
use std::path::Path;
use std::ptr::null_mut;
use undercurrent_platform_windows::current_user_sid;
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSidToSidW, GetSecurityInfo, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACE_HEADER, DACL_SECURITY_INFORMATION, EqualSid, GetAce, IsValidAcl,
    IsWellKnownSid, OWNER_SECURITY_INFORMATION, WinBuiltinAdministratorsSid, WinLocalSystemSid,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE, GetFileInformationByHandle,
};
use windows_sys::Win32::System::SystemServices::{ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE};

fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}

// The caller retains the parent pin. SQLite needs concurrent writes, but
// replacement and deletion must stay blocked until the lease is released.
pub(super) fn open_state_file(path: &Path) -> io::Result<File> {
    if path
        .file_name()
        .ok_or_else(denied)?
        .encode_wide()
        .any(|c| c == u16::from(b':'))
    {
        return Err(denied());
    }
    let file = File::options()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the file owns a live handle and info is valid writable storage.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.nNumberOfLinks != 1
        || info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0
    {
        return Err(denied());
    }
    Ok(file)
}

pub(super) fn verify_access(file: &File) -> io::Result<()> {
    let sid: Vec<_> = current_user_sid()?.encode_utf16().chain([0]).collect();
    let mut account = null_mut();
    // SAFETY: sid is NUL-terminated and account receives a LocalAlloc allocation.
    if unsafe { ConvertStringSidToSidW(sid.as_ptr(), &mut account) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut owner = null_mut();
    let mut acl = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: the handle remains live and each requested output has writable storage.
    let result = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor,
        )
    };
    // SAFETY: the descriptor owns the owner and ACL until LocalFree below.
    // Only standard allow entries have a SID at SidStart. Check its complete
    // variable length against the validated ACE before comparing it.
    let accepted = unsafe {
        result == 0
            && !owner.is_null()
            && (EqualSid(owner, account) != 0
                || IsWellKnownSid(owner, WinBuiltinAdministratorsSid) != 0)
            && !acl.is_null()
            && IsValidAcl(acl) != 0
            && (0..u32::from((*acl).AceCount)).all(|index| {
                let mut entry = null_mut();
                if GetAce(acl, index, &mut entry) == 0 || entry.is_null() {
                    return false;
                }
                let header = &*entry.cast::<ACE_HEADER>();
                match u32::from(header.AceType) {
                    ACCESS_DENIED_ACE_TYPE => true,
                    ACCESS_ALLOWED_ACE_TYPE => {
                        let offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
                        let size = usize::from(header.AceSize);
                        if size < offset + 8 {
                            return false;
                        }
                        let trustee = entry.cast::<u8>().add(offset);
                        size >= offset + 8 + 4 * usize::from(*trustee.add(1))
                            && (EqualSid(trustee.cast(), account) != 0
                                || IsWellKnownSid(trustee.cast(), WinLocalSystemSid) != 0
                                || IsWellKnownSid(trustee.cast(), WinBuiltinAdministratorsSid) != 0)
                    }
                    _ => false,
                }
            })
    };
    // SAFETY: these allocations belong to the two successful API calls above.
    unsafe {
        LocalFree(account);
        if result == 0 {
            LocalFree(descriptor);
        }
    }
    if !accepted {
        return Err(denied());
    }
    Ok(())
}
