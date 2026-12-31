use super::*;
pub(super) fn available() -> Check<()> {
    Err(ISOLATION)
}
pub(super) fn same_identity(_: u32) -> Check<()> {
    Err(ISOLATION)
}
pub(super) fn recover(_: &Path) -> Check<()> {
    Err(ISOLATION)
}
pub(super) fn pin(_: &Path, _: &Path) -> Check<(File, File, Value)> {
    Err(ISOLATION)
}
pub(super) struct Tree;
impl Tree {
    pub(super) fn create(_: &Path) -> Check<Self> {
        Err(ISOLATION)
    }
    pub(super) fn command(&self, _: &policy::Launch) -> Check<Command> {
        Err(ISOLATION)
    }
    pub(super) fn start(&self, _: &mut Command) -> Check<Child> {
        Err(ISOLATION)
    }
    pub(super) fn stop(&self) -> Check<()> {
        Err(ISOLATION)
    }
}
