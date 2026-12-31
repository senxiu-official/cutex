use super::{model::*, store::Store};
use sha2::{Digest, Sha256};
use std::{io::Cursor, path::PathBuf, sync::Barrier};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("fd-{}", uuid::Uuid::new_v4().simple())))
    }
    fn store(&self) -> Store {
        Store::open(&self.0, Limits::default()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.0.exists() {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn request(action: &str, session: &str, data: &[u8]) -> Create {
    Create {
        request_id: action.into(),
        target: Target::SessionAttachment {
            session_id: session.into(),
        },
        name: "report.pdf".into(),
        bytes: data.len() as u64,
        media_type: "application/pdf".into(),
        sha256: sha(data),
        browser_import: None,
    }
}

fn receive(
    store: &Store,
    upload: &super::store::Upload,
    actor: &str,
    index: u64,
    data: &[u8],
    at: i64,
) -> Result<u64> {
    store.receive(
        actor,
        upload,
        index,
        data.len() as u64,
        &sha(data),
        &mut Cursor::new(data),
        at,
        || Ok(()),
    )
}

fn read_download(store: &Store, file: &super::store::Attachment, at: i64) -> Vec<u8> {
    let lease = store
        .lease("owner", &format!("read-{at}-{}", file.id), file, at)
        .unwrap();
    let lease = lease["downloadId"].as_str().unwrap();
    let file = store.download_file("owner", lease, at).unwrap();
    assert!(matches!(
        store.download_file("other", lease, at),
        Err(Fault::Missing)
    ));
    let mut output = Vec::new();
    for index in 0..file.bytes.div_ceil(BLOCK) {
        let block = store.block(&file, index).unwrap();
        assert_eq!(sha(&block.data), block.sha);
        output.extend(block.data);
    }
    output
}

#[test]
fn file_data_resume_reopens_store_and_replays_confirmed_blocks() {
    let fixture = Fixture::new();
    let store = fixture.store();
    let payload = vec![7; BLOCK as usize + 13];
    let create = request("request", "cutex.sender", &payload);
    let upload = store.create("owner", &create, "session-epoch", 10).unwrap();
    assert_eq!(
        store
            .create("owner", &create, "session-epoch", 11)
            .unwrap()
            .id,
        upload.id
    );
    assert!(matches!(
        store.upload("other", &upload.id),
        Err(Fault::Missing)
    ));
    let (first, last) = payload.split_at(BLOCK as usize);
    assert_eq!(receive(&store, &upload, "owner", 1, last, 11).unwrap(), 13);
    assert_eq!(
        store.state(&upload, 0, 11).unwrap()["missingRanges"],
        serde_json::json!([{"from":0,"to":1}])
    );
    drop(store);
    let store = fixture.store();
    let upload = store.upload("owner", &upload.id).unwrap();
    assert_eq!(receive(&store, &upload, "owner", 1, last, 12).unwrap(), 13);
    assert!(matches!(
        receive(&store, &upload, "owner", 1, &[8; 13], 13),
        Err(Fault::ChunkConflict)
    ));
    assert_eq!(
        receive(&store, &upload, "owner", 0, first, 14).unwrap(),
        payload.len() as u64
    );
    let file = store.commit("owner", &upload, 15, || Ok(())).unwrap();
    let replay = store.commit("owner", &upload, 16, || Ok(())).unwrap();
    assert_eq!(file.id, replay.id);
    assert_eq!(read_download(&store, &file, 16), payload);
}

#[test]
fn file_data_concurrent_identical_contents_share_bytes_but_not_permissions() {
    let fixture = Fixture::new();
    let store = fixture.store();
    let payload = [4; 1024];
    let a = store
        .create(
            "device-a",
            &request("create", "cutex.a", &payload),
            "first",
            10,
        )
        .unwrap();
    let b = store
        .create(
            "device-b",
            &request("create", "cutex.b", &payload),
            "second",
            10,
        )
        .unwrap();
    receive(&store, &a, "device-a", 0, &payload, 11).unwrap();
    receive(&store, &b, "device-b", 0, &payload, 11).unwrap();
    let barrier = Barrier::new(2);
    let (a_file, b_file) = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            store
                .commit("device-a", &a, 12, || {
                    barrier.wait();
                    Ok(())
                })
                .unwrap()
        });
        let second = scope.spawn(|| {
            store
                .commit("device-b", &b, 12, || {
                    barrier.wait();
                    Ok(())
                })
                .unwrap()
        });
        (first.join().unwrap(), second.join().unwrap())
    });
    assert_ne!(a_file.id, b_file.id);
    assert_eq!(a_file.sha, b_file.sha);
    assert_eq!(
        std::fs::read_dir(fixture.0.join("parts")).unwrap().count(),
        2
    );
    store.prune(13).unwrap();
    assert_eq!(
        std::fs::read_dir(fixture.0.join("parts")).unwrap().count(),
        1
    );
    store
        .remove_file("owner", "remove-a", &a_file, &a_file.sha)
        .unwrap();
    store.prune(14).unwrap();
    assert_eq!(read_download(&store, &b_file, 14), payload);
    store.forget_session("cutex.b", "second").unwrap();
    store.prune(15).unwrap();
    assert_eq!(
        std::fs::read_dir(fixture.0.join("parts")).unwrap().count(),
        0
    );
    assert!(matches!(
        store.create(
            "device-b",
            &request("new", "cutex.b", &payload),
            "second",
            16
        ),
        Err(Fault::Missing)
    ));
}

#[test]
fn file_data_volume_and_quota_admission_around_full() {
    use super::store::has_headroom;
    assert!(has_headroom(10 * GIB, GIB, 800 * MIB));
    assert!(!has_headroom(10 * GIB, 700 * MIB, 800 * MIB));
    assert!(!has_headroom(10 * GIB, 64 * MIB, 0));

    let fixture = Fixture::new();
    let store = Store::open(
        &fixture.0,
        Limits {
            host_bytes: 100,
            session_bytes: 100,
            pending_bytes: 100,
        },
    )
    .unwrap();
    let data = [7; 91];
    let a = store
        .create("owner", &request("one", "cutex.a", &data), "first", 10)
        .unwrap();
    let ten = [9; 10];
    assert!(matches!(
        store.create("owner", &request("two", "cutex.b", &ten), "second", 11),
        Err(Fault::Quota)
    ));
    receive(&store, &a, "owner", 0, &data, 11).unwrap();
    let file = store.commit("owner", &a, 12, || Ok(())).unwrap();
    assert!(matches!(
        store.create("owner", &request("two", "cutex.b", &ten), "second", 12),
        Err(Fault::Quota)
    ));
    store
        .remove_file("owner", "remove", &file, &file.sha)
        .unwrap();
    store.prune(13).unwrap();
    assert!(store
        .create("owner", &request("two", "cutex.b", &ten), "second", 14)
        .is_ok());
}

#[test]
fn file_data_corrupt_object_is_quarantined_and_sent_no_further() {
    let fixture = Fixture::new();
    let store = fixture.store();
    let data = [3; 16];
    let upload = store
        .create("owner", &request("test", "cutex.a", &data), "first", 10)
        .unwrap();
    receive(&store, &upload, "owner", 0, &data, 11).unwrap();
    let file = store.commit("owner", &upload, 12, || Ok(())).unwrap();
    let part = std::fs::read_dir(fixture.0.join("parts"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let lease = store.lease("owner", "read", &file, 12).unwrap();
    let lease = lease["downloadId"].as_str().unwrap();
    std::fs::write(&part, [4; 16]).unwrap();
    assert!(matches!(store.block(&file, 0), Err(Fault::Corrupt)));
    assert!(matches!(store.block(&file, 0), Err(Fault::Gone)));
    assert_eq!(store.file(&file.id).unwrap().view()["state"], "unavailable");
    assert!(matches!(
        store.download_file("owner", lease, 13),
        Err(Fault::Gone)
    ));
    assert!(matches!(
        store.lease("owner", "revoked", &file, 13),
        Err(Fault::Gone)
    ));

    let repair = store
        .create("owner", &request("repair", "cutex.b", &data), "second", 14)
        .unwrap();
    receive(&store, &repair, "owner", 0, &data, 15).unwrap();
    let replacement = store.commit("owner", &repair, 16, || Ok(())).unwrap();
    assert_ne!(file.id, replacement.id);
    let original = store.download_file("owner", lease, 17).unwrap();
    assert_eq!(original.id, file.id);
    assert_eq!(store.block(&original, 0).unwrap().data, data);
    assert_eq!(store.block(&replacement, 0).unwrap().data, data);
    store.prune(18).unwrap();
    assert!(!part.exists());
    assert_eq!(store.usage("cutex.a").unwrap()["host"]["physicalBytes"], 16);
}

#[test]
#[cfg(windows)]
fn file_data_transient_windows_sharing_failure_keeps_object_available() {
    use std::os::windows::fs::OpenOptionsExt;

    let fixture = Fixture::new();
    let store = fixture.store();
    let data = [3; 16];
    let upload = store
        .create("owner", &request("test", "cutex.a", &data), "first", 10)
        .unwrap();
    receive(&store, &upload, "owner", 0, &data, 11).unwrap();
    let file = store.commit("owner", &upload, 12, || Ok(())).unwrap();
    let part = std::fs::read_dir(fixture.0.join("parts"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let exclusive = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&part)
        .unwrap();
    assert!(matches!(store.block(&file, 0), Err(Fault::Storage(_))));
    assert_eq!(store.file(&file.id).unwrap().view()["state"], "available");
    drop(exclusive);
    assert_eq!(store.block(&file, 0).unwrap().data, data);

    std::fs::remove_file(part).unwrap();
    assert!(matches!(store.block(&file, 0), Err(Fault::Corrupt)));
    assert_eq!(store.file(&file.id).unwrap().view()["state"], "unavailable");
}

#[test]
fn file_data_rollback_between_io_and_binding_leaves_no_confirmed_block() {
    let fixture = Fixture::new();
    let store = fixture.store();
    let data = [3; 16];
    let upload = store
        .create("owner", &request("test", "cutex.a", &data), "first", 10)
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.receive(
            "owner",
            &upload,
            0,
            16,
            &sha(&data),
            &mut Cursor::new(data),
            11,
            || panic!("simulate process interruption after synchronized data"),
        );
    }));
    assert!(result.is_err());
    drop(store);
    let store = fixture.store();
    let upload = store.upload("owner", &upload.id).unwrap();
    assert_eq!(
        store.state(&upload, 0, WRITE_TTL + 12).unwrap()["confirmedBytes"],
        0
    );
    store.prune(WRITE_TTL + 12).unwrap();
    assert_eq!(
        std::fs::read_dir(fixture.0.join("parts")).unwrap().count(),
        0
    );
    receive(&store, &upload, "owner", 0, &data, WRITE_TTL + 13).unwrap();
    assert!(store
        .commit("owner", &upload, WRITE_TTL + 14, || Ok(()))
        .is_ok());
}

#[test]
fn file_data_zero_and_hard_size_boundaries() {
    let fixture = Fixture::new();
    let store = fixture.store();
    let empty = request("zero", "cutex.a", &[]);
    let upload = store.create("owner", &empty, "first", 10).unwrap();
    let file = store.commit("owner", &upload, 11, || Ok(())).unwrap();
    assert_eq!(read_download(&store, &file, 11), Vec::<u8>::new());
    let mut large = request("big", "cutex.a", &[1]);
    large.bytes = GIB + 1;
    assert!(matches!(
        store.create("owner", &large, "first", 12),
        Err(Fault::TooLarge)
    ));
    assert_eq!(display_name("C:\\AUX"), "C__AUX");
    assert_eq!(display_name("CON.txt"), "_CON.txt");
}
