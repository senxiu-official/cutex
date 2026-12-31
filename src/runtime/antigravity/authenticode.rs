//! Check the verified primary signer's certificate, not a subject string
//! extracted separately from the PE. The caller also checks product identity.
use super::*;
use std::os::windows::ffi::OsStrExt;
use windows_sys::Win32::Security::{
    Cryptography::{
        CERT_NAME_ATTR_TYPE, CertGetNameStringW, szOID_COMMON_NAME, szOID_ORGANIZATION_NAME,
    },
    WinTrust::*,
};

pub(super) fn google(path: &Path) -> Result<()> {
    let wide: Vec<_> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let mut file = WINTRUST_FILE_INFO {
        cbStruct: std::mem::size_of::<WINTRUST_FILE_INFO>() as u32,
        pcwszFilePath: wide.as_ptr(),
        ..Default::default()
    };
    let mut data = WINTRUST_DATA {
        cbStruct: std::mem::size_of::<WINTRUST_DATA>() as u32,
        dwUIChoice: WTD_UI_NONE,
        dwUnionChoice: WTD_CHOICE_FILE,
        Anonymous: WINTRUST_DATA_0 { pFile: &mut file },
        dwStateAction: WTD_STATEACTION_VERIFY,
        // No background network traffic during a launch or offline kit check.
        dwProvFlags: WTD_CACHE_ONLY_URL_RETRIEVAL,
        ..Default::default()
    };
    let mut policy = WINTRUST_ACTION_GENERIC_VERIFY_V2;
    // SAFETY: data, file and the NUL-terminated path are live until CLOSE.
    // Provider and certificate pointers are borrowed only while state is open.
    unsafe {
        let status = WinVerifyTrust(std::ptr::null_mut(), &mut policy, (&raw mut data).cast());
        let result = (|| -> Result<()> {
            ensure!(
                status == 0,
                "agy_signature_invalid: WinVerifyTrust 0x{status:08X}"
            );
            let provider = WTHelperProvDataFromStateData(data.hWVTStateData);
            ensure!(!provider.is_null(), "agy_signer_missing: no trust provider");
            let signer = WTHelperGetProvSignerFromChain(provider, 0, 0, 0);
            ensure!(!signer.is_null(), "agy_signer_missing: no primary signer");
            let leaf = WTHelperGetProvCertFromChain(signer, 0);
            ensure!(
                !leaf.is_null() && !(*leaf).pCert.is_null(),
                "agy_signer_missing: no certificate"
            );
            for oid in [szOID_COMMON_NAME, szOID_ORGANIZATION_NAME] {
                let mut name = [0u16; 256];
                let n = CertGetNameStringW(
                    (*leaf).pCert,
                    CERT_NAME_ATTR_TYPE,
                    0,
                    oid.cast(),
                    name.as_mut_ptr(),
                    name.len() as u32,
                ) as usize;
                ensure!(
                    n > 1
                        && n <= name.len()
                        && name[..n - 1]
                            .iter()
                            .copied()
                            .eq("Google LLC".encode_utf16()),
                    "agy_signer_invalid: expected Google LLC"
                );
            }
            Ok(())
        })();
        data.dwStateAction = WTD_STATEACTION_CLOSE;
        WinVerifyTrust(std::ptr::null_mut(), &mut policy, (&raw mut data).cast());
        result
    }
}
