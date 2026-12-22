use std::sync::Mutex;

use aionui_file::{FileError, ISystemFileOpener, service::open_preview_file};

#[derive(Default)]
struct Recorder(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl ISystemFileOpener for Recorder {
    async fn open(&self, path: &str) -> Result<(), FileError> {
        self.0.lock().unwrap().push(path.to_owned());
        Ok(())
    }
}

#[tokio::test]
async fn hands_only_supported_files_to_the_system_opener() {
    let dir = tempfile::tempdir().unwrap();
    let opener = Recorder::default();
    for name in ["chart 1.PNG", "report.html", "index.Htm"] {
        let path = dir.path().join(name);
        std::fs::write(&path, "").unwrap();
        open_preview_file(&opener, &path).await.unwrap();
        assert_eq!(
            opener.0.lock().unwrap().pop().unwrap(),
            path.canonicalize().unwrap().to_str().unwrap()
        );
    }
    let path = dir.path().join("chart.png.exe");
    std::fs::write(&path, "").unwrap();
    assert!(matches!(
        open_preview_file(&opener, &path).await,
        Err(FileError::Forbidden(_))
    ));
    let missing = dir.path().join("missing.png");
    assert!(matches!(
        open_preview_file(&opener, &missing).await,
        Err(FileError::TargetNotFound)
    ));
    assert!(opener.0.lock().unwrap().is_empty());
}

#[cfg(any(unix, windows))]
#[tokio::test]
async fn a_png_alias_cannot_launch_an_unrelated_file_type() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("other.exe");
    let link = dir.path().join("alias.png");
    std::fs::write(&target, "").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&target, &link).unwrap();
    #[cfg(windows)]
    if let Err(err) = std::os::windows::fs::symlink_file(&target, &link) {
        // Windows without Developer Mode may require a privilege to create links.
        if err.raw_os_error() == Some(1314) {
            return;
        }
        panic!("{err}");
    }
    let opener = Recorder::default();
    assert!(matches!(
        open_preview_file(&opener, &link).await,
        Err(FileError::Forbidden(_))
    ));
    assert!(opener.0.lock().unwrap().is_empty());
}
