use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::Deserialize;
use serde_json::json;

use super::{store, validation, Selection};
use crate::personal_assistants::{Config, Store, Update};

/// A stored ZIP for tests. All image bytes are generated fixtures.
pub(crate) fn pack(id: &str, version: &str, private: bool) -> Vec<u8> {
    use image::{codecs::png::PngEncoder, ExtendedColorType, ImageEncoder};
    let mut body = Vec::new();
    PngEncoder::new(&mut body)
        .write_image(&[255; 256], 8, 8, ExtendedColorType::Rgba8)
        .unwrap();
    let manifest = json!({
        "format": "cutex-bubble", "formatVersion": 1, "id": id, "name": "Fixture",
        "version": version, "private": private, "density": 2,
        "light": {
            "body": {"image": "body.png", "nine": {"top": 2, "right": 2, "bottom": 2, "left": 2}},
            "padding": {"top": 1, "right": 1, "bottom": 1, "left": 1},
            "text": {"color": "#000000"}
        }
    });
    let manifest = serde_json::to_vec(&manifest).unwrap();
    zip(&[("body.png", &body), ("bubble.json", &manifest)])
}

pub(crate) fn with_library_writer(check: impl FnOnce()) {
    let library = Store::open_default().unwrap();
    let _writer = super::files::Repository::lock(library.bubble_pack_root()).unwrap();
    check();
}

fn zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    fn u16(out: &mut Vec<u8>, n: u16) {
        out.extend(n.to_le_bytes());
    }
    fn u32(out: &mut Vec<u8>, n: u32) {
        out.extend(n.to_le_bytes());
    }
    let mut output = Vec::new();
    let mut directory = Vec::new();
    for (name, bytes) in entries {
        let offset = output.len() as u32;
        let size = bytes.len() as u32;
        let mut crc = flate2::Crc::new();
        crc.update(bytes);
        u32(&mut output, 0x0403_4b50);
        u16(&mut output, 20);
        output.extend([0; 8]);
        u32(&mut output, crc.sum());
        u32(&mut output, size);
        u32(&mut output, size);
        u16(&mut output, name.len() as u16);
        u16(&mut output, 0);
        output.extend(name.as_bytes());
        output.extend(*bytes);

        u32(&mut directory, 0x0201_4b50);
        u16(&mut directory, 20);
        u16(&mut directory, 20);
        directory.extend([0; 8]);
        u32(&mut directory, crc.sum());
        u32(&mut directory, size);
        u32(&mut directory, size);
        u16(&mut directory, name.len() as u16);
        directory.extend([0; 12]);
        u32(&mut directory, offset);
        directory.extend(name.as_bytes());
    }
    let offset = output.len() as u32;
    output.extend(&directory);
    u32(&mut output, 0x0605_4b50);
    u32(&mut output, 0);
    u16(&mut output, entries.len() as u16);
    u16(&mut output, entries.len() as u16);
    u32(&mut output, directory.len() as u32);
    u32(&mut output, offset);
    u16(&mut output, 0);
    output
}

fn directory_offset(zip: &[u8]) -> usize {
    let end = zip.len() - 22;
    u32::from_le_bytes(zip[end + 16..end + 20].try_into().unwrap()) as usize
}

#[test]
fn archive_rejects_nonportable_and_case_duplicate_paths() {
    for name in ["/root.png", "sub\\body.png", "C:/body.png"] {
        assert_eq!(
            super::archive::read(&zip(&[(name, b"x")])).unwrap_err().0,
            "bad_path"
        );
    }
    let archive = zip(&[("Body.png", b"x"), ("body.png", b"y")]);
    assert_eq!(super::archive::read(&archive).unwrap_err().0, "bad_path");
}

#[test]
fn archive_rejects_declared_expansion_before_inflating() {
    let mut archive = zip(&[("image.png", b"fixture")]);
    let directory = directory_offset(&archive);
    archive[directory + 10..directory + 12].copy_from_slice(&8u16.to_le_bytes());
    archive[directory + 24..directory + 28].copy_from_slice(&4096u32.to_le_bytes());
    assert_eq!(super::archive::read(&archive).unwrap_err().0, "too_big");
}

#[test]
fn archive_rejects_overlapping_local_entries() {
    let embedded = zip(&[("inner", b"x")]);
    let local = &embedded[..directory_offset(&embedded)];
    let mut archive = zip(&[("outer", local), ("inner", b"x")]);
    let inner_central = directory_offset(&archive) + 46 + "outer".len();
    let inner_offset = 30u32 + "outer".len() as u32;
    archive[inner_central + 42..inner_central + 46].copy_from_slice(&inner_offset.to_le_bytes());
    assert_eq!(super::archive::read(&archive).unwrap_err().0, "bad_zip");
}

#[test]
fn archive_validates_data_descriptors_with_or_without_signature() {
    for signature in [false, true] {
        let mut archive = zip(&[("image", b"x")]);
        let directory = directory_offset(&archive);
        let mut descriptor = Vec::new();
        if signature {
            descriptor.extend(0x0807_4b50u32.to_le_bytes());
        }
        descriptor.extend(&archive[directory + 16..directory + 28]);
        archive[6..8].copy_from_slice(&8u16.to_le_bytes());
        archive[14..26].fill(0);
        archive[directory + 8..directory + 10].copy_from_slice(&8u16.to_le_bytes());
        let new_directory = (directory + descriptor.len()) as u32;
        archive.splice(directory..directory, descriptor);
        let end = archive.len() - 22;
        archive[end + 16..end + 20].copy_from_slice(&new_directory.to_le_bytes());
        assert_eq!(super::archive::read(&archive).unwrap()["image"], b"x");
        archive[new_directory as usize - 1] ^= 1;
        assert_eq!(super::archive::read(&archive).unwrap_err().0, "bad_zip");
    }
}

#[test]
fn upgrades_are_atomic_and_preserve_the_legacy_store_shape() {
    let root = std::env::temp_dir().join(format!("bubble-store-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let old = store::upload(
        &library,
        "owner",
        None,
        &pack("test.bubble", "1.0.0", false),
    )
    .unwrap();
    let selected = Selection {
        id: old.id.clone(),
        sha256: old.sha256.clone(),
    };
    store::set_user(&library, "owner", Some(Some(selected.clone())), Some(false)).unwrap();
    let assistant = library
        .begin(
            "owner",
            "create",
            Config {
                name: "Test".into(),
                profile: "fixture".into(),
                home_instance_id: "fixture-home".into(),
                project_ids: BTreeSet::new(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let assistant = library.bind(&assistant.id, "cutex.fixture").unwrap();
    let assistant = library
        .configure(
            "owner",
            &assistant.id,
            "bubble",
            assistant.revision,
            &Update::ChatBubble {
                chat_bubble: Some(selected),
            },
            |_| Ok(()),
        )
        .unwrap();

    // A shared user's own version series cannot replace the owner's selection.
    store::upload(
        &library,
        "u-0123456789ab",
        None,
        &pack("test.bubble", "9.0.0", false),
    )
    .unwrap();
    assert_eq!(
        store::assistant_selection(&library, &assistant.id)
            .unwrap()
            .unwrap()
            .sha256,
        old.sha256
    );
    let next = store::upload(&library, "owner", None, &pack("test.bubble", "2.0.0", true)).unwrap();
    let conn = library.connection().unwrap();
    let user = store::user_appearance(&library, "owner").unwrap();
    assert!(!user.chat_bubble_enabled);
    assert_eq!(user.chat_bubble.unwrap().sha256, next.sha256);
    assert_eq!(
        store::assistant_selection(&library, &assistant.id)
            .unwrap()
            .unwrap()
            .sha256,
        next.sha256
    );
    let updated = library.get(&assistant.id).unwrap();
    assert_eq!(updated.revision, assistant.revision + 1);
    assert!(library
        .configure(
            "owner",
            &assistant.id,
            "stale",
            assistant.revision,
            &Update::ChatBubble { chat_bubble: None },
            |_| Ok(())
        )
        .is_err());
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 4);
    let stored: String = conn
        .query_row(
            "SELECT body FROM pa_assistants WHERE id=?1",
            [&assistant.id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!stored.contains("chatBubble"));
    assert!(serde_json::from_str::<crate::personal_assistants::Assistant>(&stored).is_ok());
    let verb: String = conn
        .query_row(
            "SELECT verb FROM pa_audit WHERE assistant=?1 ORDER BY seq DESC LIMIT 1",
            [&assistant.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(verb, "chatBubbleUpgrade");
    assert!(!library
        .bubble_pack_root()
        .join("packs")
        .join(&old.sha256)
        .exists());
    assert_eq!(
        store::get(&library, &next.sha256, true).unwrap().1.unwrap(),
        pack("test.bubble", "2.0.0", true)
    );
    drop(conn);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn shared_upgrade_keeps_other_choices_and_retires_the_old_archive_after_last_use() {
    let root = std::env::temp_dir().join(format!("bubble-upgrade-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let uploader = "u-0123456789ab";
    let other = "u-9876543210ab";
    let old = store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.shared", "1.0.0", false),
    )
    .unwrap();
    let previous = Selection {
        id: old.id.clone(),
        sha256: old.sha256.clone(),
    };
    for user in [uploader, other, "owner"] {
        store::set_user(&library, user, Some(Some(previous.clone())), None).unwrap();
    }
    let assistant = library
        .begin(
            "owner",
            "shared-bubble-pa",
            Config {
                name: "Shared bubble fixture".into(),
                profile: "fixture".into(),
                home_instance_id: "fixture-home".into(),
                project_ids: BTreeSet::new(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let assistant = library.bind(&assistant.id, "cutex.fixture-shared").unwrap();
    let assistant = library
        .configure(
            "owner",
            &assistant.id,
            "shared-bubble-select",
            assistant.revision,
            &Update::ChatBubble {
                chat_bubble: Some(previous.clone()),
            },
            |_| Ok(()),
        )
        .unwrap();
    let next = store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.shared", "2.0.0", false),
    )
    .unwrap();
    assert_eq!(
        store::user_appearance(&library, uploader)
            .unwrap()
            .chat_bubble
            .unwrap()
            .sha256,
        next.sha256
    );
    for user in [other, "owner"] {
        assert_eq!(
            store::user_appearance(&library, user)
                .unwrap()
                .chat_bubble
                .unwrap(),
            previous
        );
    }
    assert_eq!(
        store::assistant_selection(&library, &assistant.id).unwrap(),
        Some(previous.clone())
    );
    assert_eq!(
        library.get(&assistant.id).unwrap().revision,
        assistant.revision
    );
    let users = BTreeSet::from([other.into(), uploader.into(), "owner".into()]);
    let first =
        serde_json::to_value(store::list(&library, "owner", &users, "", 1).unwrap()).unwrap();
    let cursor = first["nextCursor"].as_str().unwrap();
    let second =
        serde_json::to_value(store::list(&library, "owner", &users, cursor, 1).unwrap()).unwrap();
    assert!(second["nextCursor"].is_null());
    let old_entry = [&first["bubbles"][0], &second["bubbles"][0]]
        .into_iter()
        .find(|item| item["sha256"] == old.sha256)
        .unwrap();
    assert_eq!(
        old_entry["newerVersion"],
        json!({"version": "2.0.0", "sha256": next.sha256})
    );
    assert_eq!(old_entry["usedBy"].as_array().unwrap().len(), 3);
    store::set_user(&library, other, Some(None), None).unwrap();
    assert!(store::get(&library, &old.sha256, false).is_ok());
    store::set_user(&library, "owner", Some(None), None).unwrap();
    assert!(store::get(&library, &old.sha256, false).is_ok());
    library
        .configure(
            "owner",
            &assistant.id,
            "shared-bubble-clear",
            assistant.revision,
            &Update::ChatBubble { chat_bubble: None },
            |_| Ok(()),
        )
        .unwrap();
    assert!(store::get(&library, &old.sha256, false).is_err());
    assert!(!library
        .bubble_pack_root()
        .join("packs")
        .join(&old.sha256)
        .exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn staged_files_are_reconciled_against_committed_metadata() {
    use sha2::{Digest, Sha256};

    let root = std::env::temp_dir().join(format!("bubble-recovery-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let orphan = pack("fixture.orphan", "1.0.0", false);
    let orphan_sha = format!("{:x}", Sha256::digest(&orphan));
    let pack_root = library.bubble_pack_root();
    {
        let files = super::files::Repository::lock(pack_root.clone()).unwrap();
        files.stage(&orphan_sha, &orphan).unwrap();
    }
    assert!(pack_root.join("packs").join(&orphan_sha).exists());

    let committed = pack("fixture.committed", "1.0.0", false);
    let item = store::upload(&library, "owner", None, &committed).unwrap();
    assert!(!pack_root.join("packs").join(&orphan_sha).exists());
    {
        let files = super::files::Repository::lock(pack_root.clone()).unwrap();
        files.stage(&item.sha256, &committed).unwrap();
    }
    assert!(
        !store::upload(&library, "owner", None, &committed)
            .unwrap()
            .created
    );
    assert!(!pack_root.join("pending").exists());
    assert_eq!(
        store::get(&library, &item.sha256, true).unwrap().1.unwrap(),
        committed
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn downloads_share_the_repository_lock_and_time_out_behind_a_staged_upload() {
    use std::time::{Duration, Instant};

    let root = std::env::temp_dir().join(format!("bubble-download-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let bytes = pack("fixture.download", "1.0.0", false);
    let item = store::upload(&library, "owner", None, &bytes).unwrap();
    let pack_root = library.bubble_pack_root();
    let reader = super::files::Repository::read_lock(pack_root.clone()).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let downloaded = store::get(&library, &item.sha256, true).unwrap().1.unwrap();
                assert_eq!(downloaded, bytes);
            });
        }
    });
    drop(reader);

    let writer = super::files::Repository::lock(pack_root).unwrap();
    let next = pack("fixture.download", "2.0.0", false);
    let next_sha = format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(&next));
    writer.stage(&next_sha, &next).unwrap();
    let started = Instant::now();
    let fault = store::get(&library, &item.sha256, true).unwrap_err();
    let elapsed = started.elapsed();
    let fault = fault.downcast_ref::<store::BubbleError>().unwrap();
    assert_eq!((fault.status, fault.code), (503, "bubble_library_busy"));
    assert!(
        elapsed >= super::files::READ_WAIT && elapsed < Duration::from_secs(3),
        "{elapsed:?}"
    );
    drop(writer);
    store::sweep_page(&library, "").unwrap();
    assert_eq!(
        store::get(&library, &item.sha256, true).unwrap().1.unwrap(),
        bytes
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn sweep_retries_deferred_deletes_and_retires_versions_unreferenced_after_rollback() {
    let root = std::env::temp_dir().join(format!("bubble-sweep-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let uploader = "u-0123456789ab";
    let old = store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.rollback", "1.0.0", false),
    )
    .unwrap();
    let assistant = library
        .begin(
            "owner",
            "rollback-pa",
            Config {
                name: "Rollback fixture".into(),
                profile: "fixture".into(),
                home_instance_id: "fixture-home".into(),
                project_ids: BTreeSet::new(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let assistant = library
        .bind(&assistant.id, "cutex.fixture-rollback")
        .unwrap();
    library
        .configure(
            "owner",
            &assistant.id,
            "rollback-bubble",
            assistant.revision,
            &Update::ChatBubble {
                chat_bubble: Some(Selection {
                    id: old.id.clone(),
                    sha256: old.sha256.clone(),
                }),
            },
            |_| Ok(()),
        )
        .unwrap();
    let new = store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.rollback", "2.0.0", false),
    )
    .unwrap();
    let deferred = store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.deferred", "1.0.0", false),
    )
    .unwrap();
    store::set_user(
        &library,
        "owner",
        Some(Some(Selection {
            id: deferred.id,
            sha256: deferred.sha256.clone(),
        })),
        None,
    )
    .unwrap();
    store::upload(
        &library,
        uploader,
        None,
        &pack("fixture.deferred", "2.0.0", false),
    )
    .unwrap();

    let pack_root = library.bubble_pack_root();
    let files = pack_root.join("packs");
    let guard = super::files::Repository::lock(pack_root).unwrap();
    store::set_user(&library, "owner", Some(None), None).unwrap();
    assert!(files.join(&deferred.sha256).is_file());
    drop(guard);

    // The old daemon knows the PA tables. SQLite cascades the new choice row.
    let conn = library.connection().unwrap();
    conn.execute("DELETE FROM pa_audit WHERE assistant=?1", [&assistant.id])
        .unwrap();
    conn.execute("DELETE FROM pa_assistants WHERE id=?1", [&assistant.id])
        .unwrap();
    drop(conn);
    assert!(files.join(&old.sha256).is_file());
    assert!(store::sweep_page(&library, "").unwrap().is_none());
    assert!(!files.join(&deferred.sha256).exists());
    assert!(!files.join(&old.sha256).exists());
    assert!(files.join(&new.sha256).is_file());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn uploader_cap_rejects_an_extra_pack_and_preserves_existing_archives() {
    let root = std::env::temp_dir().join(format!("bubble-quota-{}", uuid::Uuid::new_v4()));
    let library = Store::open(&root).unwrap();
    let mut stored_bytes = 0;
    for index in 0..50 {
        let bytes = pack(&format!("fixture.pack-{index}"), "1.0.0", false);
        stored_bytes += bytes.len();
        store::upload(&library, "owner", None, &bytes).unwrap();
    }
    let bytes = pack("fixture.excess", "1.0.0", false);
    let fault = store::upload(&library, "owner", None, &bytes)
        .err()
        .unwrap();
    let fault = fault.downcast_ref::<store::BubbleError>().unwrap();
    assert_eq!(
        (fault.status, fault.code),
        (409, "bubble_uploader_quota_exceeded")
    );
    assert_eq!(
        fault.details,
        json!({
            "limit": {"packs": 50, "bytes": 200 * 1024 * 1024},
            "usage": {"packs": 50, "bytes": stored_bytes},
        })
    );
    let packs = std::fs::read_dir(library.bubble_pack_root().join("packs"))
        .unwrap()
        .count();
    assert_eq!(packs, 50);
    let bytes = pack("fixture.pack-0", "2.0.0", false);
    assert!(
        store::upload(&library, "owner", None, &bytes)
            .unwrap()
            .created
    );
    let packs = std::fs::read_dir(library.bubble_pack_root().join("packs"))
        .unwrap()
        .count();
    assert_eq!(packs, 50);
    std::fs::remove_dir_all(root).unwrap();
}

#[derive(Deserialize)]
struct Index {
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    kind: String,
    path: String,
    expect: String,
}

fn read_folder(root: &Path, dir: &Path, files: &mut BTreeMap<String, Vec<u8>>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            read_folder(root, &path, files);
        } else {
            assert!(kind.is_file());
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .replace('\\', "/");
            files.insert(relative, std::fs::read(path).unwrap());
        }
    }
}

#[test]
#[ignore = "requires the pinned P1 shared fixture index in CUTEX_BUBBLE_VECTORS"]
fn shared_p1_validation_vectors() {
    let index = crate::config::env::var_os("CUTEX_BUBBLE_VECTORS").expect("P1 fixture index");
    let index = Path::new(&index);
    let root = index.parent().unwrap();
    let index: Index = serde_json::from_slice(&std::fs::read(index).unwrap()).unwrap();
    let mut failures = Vec::new();
    let total = index.cases.len();
    for case in index.cases {
        assert!(super::archive::safe_path(&case.path));
        let path = root.join(case.path);
        let actual = match case.kind.as_str() {
            "zip" => validation::validate(&std::fs::read(path).unwrap()),
            "folder" => {
                let mut files = BTreeMap::new();
                read_folder(&path, &path, &mut files);
                validation::validate_files(&files)
            }
            _ => panic!("unknown P1 case type"),
        };
        let code = actual.err().map_or("ok", |error| error.0);
        if code != case.expect {
            failures.push(format!(
                "{}: got {code}, expected {}",
                case.name, case.expect
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    println!("{total} shared P1 vectors matched");
}
