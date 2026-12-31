//! Native session directories outside `projects`. The account root, shared
//! task lists and Claude Code lock files have no part in a history transfer.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum SessionDirectory {
    Tasks,
    FileHistory,
}

impl SessionDirectory {
    pub(crate) const ALL: [Self; 2] = [Self::Tasks, Self::FileHistory];

    pub(super) fn name(self) -> &'static OsStr {
        OsStr::new(match self {
            Self::Tasks => "tasks",
            Self::FileHistory => "file-history",
        })
    }

    fn plan(self, tree: &Arc<Dir>) -> anyhow::Result<(Vec<PlannedFile>, Vec<PathBuf>)> {
        let mut files = Vec::new();
        let mut directories = Vec::new();
        let ignore = (self == Self::Tasks).then(|| OsStr::new(".lock"));
        collect(tree, Path::new(""), 0, &mut files, &mut directories, ignore)?;
        Ok((files, directories))
    }

    fn fingerprint_at(
        self,
        parent: &Arc<Dir>,
        native_name: &OsStr,
    ) -> anyhow::Result<Option<String>> {
        let Some(tree) = optional_directory(parent, native_name)? else {
            return Ok(None);
        };
        let (files, directories) = self.plan(&tree)?;
        let mut fingerprint = Sha256::new();
        fingerprint.update(b"cutex-claude-account-session-directory/v1\0");
        fingerprint_tree(&mut fingerprint, files, directories)?;
        Ok(Some(format!("{:x}", fingerprint.finalize())))
    }

    pub(crate) fn fingerprint(
        self,
        home: &Path,
        native_id: &str,
    ) -> anyhow::Result<Option<String>> {
        validate_id(native_id)?;
        let Some(parent) = optional_directory(&Dir::absolute(home)?, self.name())? else {
            return Ok(None);
        };
        self.fingerprint_at(&parent, OsStr::new(native_id))
    }

    pub(crate) fn prepare(
        self,
        source: &Path,
        target: &Path,
        native_id: &str,
        operation: uuid::Uuid,
    ) -> anyhow::Result<Option<String>> {
        validate_id(native_id)?;
        let Some(parent) = optional_directory(&Dir::absolute(source)?, self.name())? else {
            return Ok(None);
        };
        let Some(tree) = optional_directory(&parent, OsStr::new(native_id))? else {
            return Ok(None);
        };
        let (files, directories) = self.plan(&tree)?;
        let target = Dir::absolute(target)?.directory_or_create(self.name())?;
        let prepared = prepared(operation);
        let staged = target.new_directory(&prepared)?;
        copy_tree(&staged, &files, &directories).with_context(|| {
            format!(
                "partial Claude account transfer retained at {}",
                staged.path.display()
            )
        })?;
        let copied = self.fingerprint_at(&target, &prepared)?;
        ensure!(
            copied == self.fingerprint_at(&parent, OsStr::new(native_id))?,
            "prepared Claude session directory differs from the source"
        );
        Ok(copied)
    }

    pub(crate) fn retain(
        self,
        home: &Path,
        native_id: &str,
        operation: uuid::Uuid,
        expected: Option<&str>,
    ) -> anyhow::Result<()> {
        validate_id(native_id)?;
        let Some(parent) = optional_directory(&Dir::absolute(home)?, self.name())? else {
            ensure!(
                expected.is_none(),
                "previous Claude session directory is missing"
            );
            return Ok(());
        };
        let live = OsStr::new(native_id);
        let backup = OsString::from(format!(".cutex-account-switch-{operation}.retained"));
        let previous = retained_entry(&parent, live, &backup)?;
        ensure!(
            self.fingerprint_at(&parent, previous)?.as_deref() == expected,
            "target Claude session directory differs from the last verified copy"
        );
        if previous == live && expected.is_some() {
            rename_directory(&parent, live, &backup)?;
        }
        Ok(())
    }

    pub(crate) fn publish(
        self,
        home: &Path,
        native_id: &str,
        operation: uuid::Uuid,
        expected: Option<&str>,
    ) -> anyhow::Result<()> {
        validate_id(native_id)?;
        let Some(parent) = optional_directory(&Dir::absolute(home)?, self.name())? else {
            ensure!(
                expected.is_none(),
                "prepared Claude session directory is missing"
            );
            return Ok(());
        };
        let live = OsStr::new(native_id);
        let staged = prepared(operation);
        let current = retained_entry(&parent, live, &staged)?;
        ensure!(
            self.fingerprint_at(&parent, current)?.as_deref() == expected,
            "prepared Claude session directory changed before publication"
        );
        if current == staged.as_os_str() {
            rename_directory(&parent, &staged, live)?;
        }
        Ok(())
    }

    pub(crate) fn remove_retained(self, home: &Path, operation: uuid::Uuid) -> anyhow::Result<()> {
        let Some(parent) = optional_directory(&Dir::absolute(home)?, self.name())? else {
            return Ok(());
        };
        remove_retained_entry(&parent, &format!(".cutex-account-switch-{operation}.retained"), Kind::Directory)
    }
}

fn prepared(operation: uuid::Uuid) -> OsString {
    format!(".cutex-account-switch-{operation}.prepared").into()
}

fn optional_directory(parent: &Arc<Dir>, name: &OsStr) -> anyhow::Result<Option<Arc<Dir>>> {
    match parent.directory(name) {
        Ok(directory) => Ok(Some(directory)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn rename_directory(parent: &Arc<Dir>, from: &OsStr, to: &OsStr) -> anyhow::Result<()> {
    let identity = file_identity(&parent.directory(from)?.file)?;
    parent.rename_entry(from, to, identity, Kind::Directory)?;
    parent.sync()?;
    Ok(())
}
