//! The object_store byte store over the local filesystem.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::time::{Duration, SystemTime};

use batch_gateway_core::files::store::{
    FileStore as _,
    object_store_adapter::{LocalStoreError, ObjectStoreFileStore},
};
use common::TempDir;

const HOUR: Duration = Duration::from_secs(3_600);

fn store(dir: &TempDir) -> ObjectStoreFileStore {
    ObjectStoreFileStore::local(dir.path(), HOUR).unwrap()
}

#[tokio::test]
async fn round_trip() {
    let dir = TempDir::new();
    common::round_trip(&store(&dir)).await;
    assert!(dir.files().is_empty(), "{:?}", dir.files());
}

#[tokio::test]
async fn multipart() {
    let dir = TempDir::new();
    let keys = common::multipart(&store(&dir)).await;
    let mut expected = keys.clone();
    expected.sort();
    assert_eq!(dir.files(), expected, "no staging files remain");
}

#[tokio::test]
async fn unfinished_writes_publish_nothing() {
    let dir = TempDir::new();
    common::unfinished_writes_publish_nothing(&store(&dir)).await;
    assert!(
        dir.files().is_empty(),
        "no staging files remain: {:?}",
        dir.files()
    );
}

#[tokio::test]
async fn writer_enforces_its_reservation() {
    let dir = TempDir::new();
    common::writer_enforces_its_reservation(&store(&dir)).await;
}

#[tokio::test]
async fn delete_is_idempotent() {
    let dir = TempDir::new();
    common::delete_is_idempotent(&store(&dir)).await;
    assert!(dir.files().is_empty(), "{:?}", dir.files());
}

#[tokio::test]
async fn invalid_keys_are_rejected() {
    let dir = TempDir::new();
    common::invalid_keys_are_rejected(&store(&dir)).await;
    assert!(dir.files().is_empty());
}

#[tokio::test]
async fn objects_land_at_their_key_under_the_root() {
    let dir = TempDir::new();
    let key = common::key();
    common::write(&store(&dir), &key, b"abc", 3).await;
    assert_eq!(std::fs::read(dir.path().join(&key)).unwrap(), b"abc");
}

#[tokio::test]
async fn local_creates_a_missing_root_and_rejects_a_file_root() {
    let dir = TempDir::new();
    let nested = dir.path().join("a/b/c");
    let store = ObjectStoreFileStore::local(&nested, HOUR).unwrap();
    common::round_trip(&store).await;
    assert!(nested.is_dir());

    let file = dir.path().join("plain-file");
    std::fs::write(&file, b"x").unwrap();
    assert!(matches!(
        ObjectStoreFileStore::local(&file, HOUR),
        Err(LocalStoreError::CreateRoot(_))
    ));
}

#[test]
fn identity_is_the_canonical_root() {
    let dir = TempDir::new();
    let nested = dir.path().join("x/../y");
    std::fs::create_dir_all(dir.path().join("x")).unwrap();
    let store = ObjectStoreFileStore::local(&nested, HOUR).unwrap();
    let canonical = std::fs::canonicalize(dir.path().join("y")).unwrap();
    assert_eq!(
        store.identity().as_str(),
        format!("file://{}", canonical.display())
    );
    let again = ObjectStoreFileStore::local(&dir.path().join("y"), HOUR).unwrap();
    assert_eq!(again.identity(), store.identity());
    let other = ObjectStoreFileStore::local(&dir.path().join("z"), HOUR).unwrap();
    assert_ne!(other.identity(), store.identity());
}

fn age(path: &std::path::Path, by: Duration) {
    let file = std::fs::File::options().write(true).open(path).unwrap();
    file.set_modified(SystemTime::now() - by).unwrap();
}

#[tokio::test]
async fn opening_removes_only_stale_staging_files() {
    let dir = TempDir::new();
    let files = dir.path().join("files");
    std::fs::create_dir_all(&files).unwrap();
    let stale = files.join("0123abcd#1");
    let fresh = files.join("4567cdef#2");
    let old_object = files.join("89abcdef");
    let unrelated = files.join("notes#draft");
    for path in [&stale, &fresh, &old_object, &unrelated] {
        std::fs::write(path, b"partial").unwrap();
    }
    for path in [&stale, &old_object, &unrelated] {
        age(path, Duration::from_secs(7_200));
    }
    let store = ObjectStoreFileStore::local(dir.path(), HOUR).unwrap();
    assert!(
        !stale.exists(),
        "a staging file older than the threshold is removed"
    );
    assert!(fresh.exists(), "a staging file of a live write is kept");
    assert!(old_object.exists(), "objects are never removed");
    assert!(
        unrelated.exists(),
        "only `#<digits>` names are staging files"
    );
    assert_eq!(
        common::read_all(&store, "files/89abcdef").await.unwrap(),
        b"partial"
    );
}

#[tokio::test]
async fn periodic_cleanup_removes_aged_remnants_without_reopening() {
    let dir = TempDir::new();
    let files = dir.path().join("files");
    std::fs::create_dir_all(&files).unwrap();
    let remnant = files.join("crashed#1");
    let fresh = files.join("active#2");
    let unrelated = files.join("notes#draft");
    let committed = files.join("committed");
    for path in [&remnant, &fresh, &unrelated, &committed] {
        std::fs::write(path, b"bytes").unwrap();
    }
    let store = store(&dir);
    assert!(
        remnant.exists(),
        "a quick restart keeps a recent crash remnant"
    );
    assert_eq!(store.reap_staging().await.unwrap(), 0);
    for path in [&remnant, &unrelated, &committed] {
        age(path, Duration::from_secs(7_200));
    }
    store.delete("files/crashed").await.unwrap();
    assert_eq!(store.reap_staging().await.unwrap(), 1);
    assert!(!remnant.exists());
    assert!(fresh.exists(), "an active write is kept");
    assert!(unrelated.exists());
    assert!(committed.exists());
    assert_eq!(store.reap_staging().await.unwrap(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn staging_cleanup_does_not_follow_symlinks() {
    let dir = TempDir::new();
    let outside = TempDir::new();
    let remnant = outside.path().join("object#1");
    std::fs::write(&remnant, b"outside store").unwrap();
    age(&remnant, Duration::from_secs(7_200));
    let store = store(&dir);
    std::os::unix::fs::symlink(outside.path(), dir.path().join("linked-dir")).unwrap();
    std::os::unix::fs::symlink(&remnant, dir.path().join("linked-file#1")).unwrap();
    assert_eq!(store.reap_staging().await.unwrap(), 0);
    assert!(remnant.exists());
}
