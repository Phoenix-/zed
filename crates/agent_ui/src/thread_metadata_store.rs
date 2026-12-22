use std::{
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

use agent::{ThreadStore, ZED_AGENT_ID};
use agent_client_protocol::v2::schema as acp;
use anyhow::Context as _;
use chrono::{DateTime, Utc};
use collections::{HashMap, HashSet};
use db::{
    kvp::KeyValueStore,
    sqlez::{
        bindable::{Bind, Column},
        domain::Domain,
        statement::Statement,
        thread_safe_connection::ThreadSafeConnection,
    },
    sqlez_macros::sql,
};
use fs::Fs;
use futures::{FutureExt, future::Shared};
use gpui::{AppContext as _, Entity, Global, Subscription, Task, TaskExt, WeakEntity};
pub use project::WorktreePaths;
use project::{AgentId, delta_checkout_short_name, linked_worktree_short_name};
use remote::RemoteConnectionOptions;
use ui::{App, Context, SharedString, ThreadItemWorktreeInfo, WorktreeKind};
use util::{ResultExt as _, paths::PathStyle};
use workspace::{PathList, SerializedWorkspaceLocation, WorkspaceDb};

use crate::{DEFAULT_THREAD_TITLE, agent_connection_store::AgentConnectedState};

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, serde::Serialize, serde::Deserialize)]
pub struct ThreadId(uuid::Uuid);

impl ThreadId {
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub(crate) fn for_import(agent: &str, remote: Option<&str>, session: &str) -> Self {
        const NAMESPACE: uuid::Uuid = uuid::Uuid::from_u128(0xf0c9b510_9d88_5bdc_a76f_42b9196f851b);
        let mut name = Vec::new();
        for value in [Some(agent), remote, Some(session)] {
            match value {
                Some(value) => {
                    name.push(1);
                    name.extend_from_slice(&(value.len() as u64).to_be_bytes());
                    name.extend_from_slice(value.as_bytes());
                }
                None => name.push(0),
            }
        }
        Self(uuid::Uuid::new_v5(&NAMESPACE, &name))
    }

    /// Stable, hyphenated string form suitable for use as a key.
    pub fn to_key_string(&self) -> String {
        self.0.hyphenated().to_string()
    }
}

impl Bind for ThreadId {
    fn bind(&self, statement: &Statement, start_index: i32) -> anyhow::Result<i32> {
        self.0.bind(statement, start_index)
    }
}

impl Column for ThreadId {
    fn column(statement: &mut Statement, start_index: i32) -> anyhow::Result<(Self, i32)> {
        let (uuid, next) = Column::column(statement, start_index)?;
        Ok((ThreadId(uuid), next))
    }
}

const THREAD_REMOTE_CONNECTION_MIGRATION_KEY: &str = "thread-metadata-remote-connection-backfill";
const THREAD_ID_MIGRATION_KEY: &str = "thread-metadata-thread-id-backfill";

/// List all sidebar thread metadata from an arbitrary SQLite connection.
///
/// This is used to read thread metadata from another release channel's
/// database without opening a full `ThreadSafeConnection`.
pub(crate) fn list_thread_metadata_from_connection(
    connection: &db::sqlez::connection::Connection,
) -> anyhow::Result<Vec<ThreadMetadata>> {
    match connection.select::<ThreadMetadata>(ThreadMetadataDb::LIST_QUERY) {
        Ok(mut list_thread_metadata) => list_thread_metadata(),
        // Thread import reads the database of another release channel, whose migrations may not have added `delta_clones` yet.
        Err(_) => connection
            .select::<ThreadMetadata>(ThreadMetadataDb::LIST_QUERY_WITHOUT_DELTA_CLONES)?(
        ),
    }
}

/// Run the `ThreadMetadataDb` migrations on a raw connection.
///
/// This is used in tests to set up the sidebar_threads schema in a
/// temporary database.
#[cfg(test)]
pub(crate) fn run_thread_metadata_migrations(connection: &db::sqlez::connection::Connection) {
    connection
        .migrate(
            ThreadMetadataDb::NAME,
            ThreadMetadataDb::MIGRATIONS,
            &mut |_, _, _| false,
        )
        .expect("thread metadata migrations should succeed");
}

pub fn init(cx: &mut App) {
    ThreadMetadataStore::init_global(cx);
    let migration_task = migrate_thread_metadata(cx);
    migrate_thread_remote_connections(cx, migration_task);
    migrate_thread_ids(cx);
}

/// Migrate existing thread metadata from native agent thread store to the new metadata storage.
/// We skip migrating threads that do not have a project.
///
/// TODO: Remove this after N weeks of shipping the sidebar
fn migrate_thread_metadata(cx: &mut App) -> Task<anyhow::Result<()>> {
    let store = ThreadMetadataStore::global(cx);
    let db = store.read(cx).db.clone();
    let thread_store = ThreadStore::global(cx);
    let thread_store_ready = thread_store.read(cx).reload_task();

    cx.spawn(async move |cx| {
        // Wait for `ThreadStore`'s initial reload to complete. Without this,
        // reading `entries()` races with the store's async population from
        // disk and usually observes an empty iterator, silently skipping the
        // migration on every launch. The regression test
        // `test_migration_awaits_thread_store_reload` pins this behavior.
        thread_store_ready.await;

        let existing_list = db.list()?;
        let existing_session_ids: HashSet<Arc<str>> = existing_list
            .into_iter()
            .filter_map(|m| m.session_id.map(|s| s.0))
            .collect();

        let mut to_migrate = thread_store.read_with(cx, |store, _cx| {
            store
                .entries()
                .filter_map(|entry| {
                    if existing_session_ids.contains(&entry.id.0) {
                        return None;
                    }

                    Some(ThreadMetadata {
                        thread_id: ThreadId::new(),
                        session_id: Some(entry.id),
                        agent_id: ZED_AGENT_ID.clone(),
                        title: if entry.title.is_empty()
                            || entry.title.as_ref() == DEFAULT_THREAD_TITLE
                        {
                            None
                        } else {
                            Some(entry.title)
                        },
                        title_override: None,
                        updated_at: entry.updated_at,
                        created_at: entry.created_at,
                        interacted_at: None,
                        worktree_paths: WorktreePaths::from_folder_paths(&entry.folder_paths),
                        remote_connection: None,
                        archived: true,
                    })
                })
                .collect::<Vec<_>>()
        });

        if to_migrate.is_empty() {
            return anyhow::Ok(());
        }

        // For each batch of newly-migrated threads, keep the 5 most recent
        // per project unarchived. Previously this was gated on
        // `is_first_migration` (an empty `sidebar_threads`), which meant any
        // subsequent batch of newly-discovered legacy threads got migrated as
        // fully archived. Running the rescue per-batch keeps the behavior
        // idempotent across partial migrations and re-runs.
        let mut per_project: HashMap<PathList, Vec<&mut ThreadMetadata>> = HashMap::default();
        for entry in &mut to_migrate {
            if entry.worktree_paths.is_empty() {
                continue;
            }
            per_project
                .entry(entry.worktree_paths.folder_path_list().clone())
                .or_default()
                .push(entry);
        }
        for entries in per_project.values_mut() {
            entries.sort_by_key(|entry| std::cmp::Reverse(entry.updated_at));
            for entry in entries.iter_mut().take(5) {
                entry.archived = false;
            }
        }

        log::info!("Migrating {} thread store entries", to_migrate.len());

        // Manually save each entry to the database and call reload, otherwise
        // we'll end up triggering lots of reloads after each save
        for entry in to_migrate {
            db.save(entry).await?;
        }

        log::info!("Finished migrating thread store entries");

        let _ = store.update(cx, |store, cx| store.reload(cx));
        anyhow::Ok(())
    })
}

pub(crate) type WorktreePathColumns = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

pub(crate) fn worktree_paths_from_columns(
    (
        folder_paths,
        folder_paths_order,
        main_worktree_paths,
        main_worktree_paths_order,
        delta_clones,
    ): WorktreePathColumns,
) -> WorktreePaths {
    let path_list = |paths: Option<String>, order: Option<String>| {
        paths
            .map(|paths| {
                PathList::deserialize(&util::path_list::SerializedPathList {
                    paths,
                    order: order.unwrap_or_default(),
                })
            })
            .unwrap_or_default()
    };
    WorktreePaths::from_path_lists(
        path_list(main_worktree_paths, main_worktree_paths_order),
        path_list(folder_paths, folder_paths_order),
    )
    .unwrap_or_else(|_| WorktreePaths::default())
    .with_serialized_delta_clones(delta_clones.as_deref())
}

fn migrate_thread_remote_connections(cx: &mut App, migration_task: Task<anyhow::Result<()>>) {
    let store = ThreadMetadataStore::global(cx);
    let db = store.read(cx).db.clone();
    let kvp = KeyValueStore::global(cx);
    let workspace_db = WorkspaceDb::global(cx);
    let fs = <dyn Fs>::global(cx);

    cx.spawn(async move |cx| -> anyhow::Result<()> {
        migration_task.await?;

        if kvp
            .read_kvp(THREAD_REMOTE_CONNECTION_MIGRATION_KEY)?
            .is_some()
        {
            return Ok(());
        }

        let recent_workspaces = workspace_db
            .recent_project_workspaces_ungrouped(fs.as_ref())
            .await?;

        let mut local_path_lists = HashSet::<PathList>::default();
        let mut remote_path_lists = HashMap::<PathList, RemoteConnectionOptions>::default();

        recent_workspaces
            .iter()
            .filter(|workspace| {
                !workspace.paths.is_empty()
                    && matches!(workspace.location, SerializedWorkspaceLocation::Local)
            })
            .for_each(|workspace| {
                local_path_lists.insert(workspace.paths.clone());
            });

        for workspace in recent_workspaces {
            match workspace.location {
                SerializedWorkspaceLocation::Remote(remote_connection)
                    if !local_path_lists.contains(&workspace.paths) =>
                {
                    remote_path_lists
                        .entry(workspace.paths)
                        .or_insert(remote_connection);
                }
                _ => {}
            }
        }

        let mut reloaded = false;
        for metadata in db.list()? {
            if metadata.remote_connection.is_some() {
                continue;
            }

            if let Some(remote_connection) = remote_path_lists
                .get(metadata.folder_paths())
                .or_else(|| remote_path_lists.get(metadata.main_worktree_paths()))
            {
                db.save(ThreadMetadata {
                    remote_connection: Some(remote_connection.clone()),
                    ..metadata
                })
                .await?;
                reloaded = true;
            }
        }

        let reloaded_task = reloaded
            .then_some(store.update(cx, |store, cx| store.reload(cx)))
            .unwrap_or(Task::ready(()).shared());

        kvp.write_kvp(
            THREAD_REMOTE_CONNECTION_MIGRATION_KEY.to_string(),
            "1".to_string(),
        )
        .await?;
        reloaded_task.await;

        Ok(())
    })
    .detach_and_log_err(cx);
}

fn migrate_thread_ids(cx: &mut App) {
    let store = ThreadMetadataStore::global(cx);
    let db = store.read(cx).db.clone();
    let kvp = KeyValueStore::global(cx);

    cx.spawn(async move |cx| -> anyhow::Result<()> {
        if kvp.read_kvp(THREAD_ID_MIGRATION_KEY)?.is_some() {
            return Ok(());
        }

        let mut reloaded = false;
        for metadata in db.list()? {
            db.save(metadata).await?;
            reloaded = true;
        }

        let reloaded_task = reloaded
            .then_some(store.update(cx, |store, cx| store.reload(cx)))
            .unwrap_or(Task::ready(()).shared());

        kvp.write_kvp(THREAD_ID_MIGRATION_KEY.to_string(), "1".to_string())
            .await?;
        reloaded_task.await;

        Ok(())
    })
    .detach_and_log_err(cx);
}

struct GlobalThreadMetadataStore(Entity<ThreadMetadataStore>);
impl Global for GlobalThreadMetadataStore {}

/// Lightweight metadata for any thread (native or ACP), enough to populate
/// the sidebar list and route to the correct load path when clicked.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadMetadata {
    pub thread_id: ThreadId,
    pub session_id: Option<acp::SessionId>,
    pub agent_id: AgentId,
    pub title: Option<SharedString>,
    /// Local rename that takes precedence until an external agent confirms the stored title.
    pub title_override: Option<SharedString>,
    pub updated_at: DateTime<Utc>,
    pub created_at: Option<DateTime<Utc>>,
    /// When a user last interacted to send a message (including queueing).
    /// Doesn't include the time when a queued message is fired.
    pub interacted_at: Option<DateTime<Utc>>,
    pub worktree_paths: WorktreePaths,
    pub remote_connection: Option<RemoteConnectionOptions>,
    pub archived: bool,
}

impl ThreadMetadata {
    fn merge_session_state(&mut self, other: &Self) {
        if self.session_id.is_none() {
            self.session_id = other.session_id.clone();
        }
        if self.title_override.is_none() {
            self.title_override = other.title_override.clone();
        }
        if self.title.is_none() {
            self.title = other.title.clone();
        }
        self.interacted_at = self.interacted_at.max(other.interacted_at);
        self.created_at = match (self.created_at, other.created_at) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (left, right) => left.or(right),
        };
        self.updated_at = self.updated_at.max(other.updated_at);
        self.archived &= other.archived;
        for (main, folder) in other.worktree_paths.ordered_pairs() {
            self.worktree_paths.add_path(main, folder);
        }
    }
    /// A thread is a draft until its first message is sent, at which point
    /// it gets an ACP `session_id`.
    pub fn is_draft(&self) -> bool {
        self.session_id.is_none()
    }

    pub fn display_title(&self) -> SharedString {
        self.title()
            .unwrap_or_else(|| crate::DEFAULT_THREAD_TITLE.into())
    }

    pub fn title(&self) -> Option<SharedString> {
        self.title_override.clone().or_else(|| self.title.clone())
    }

    pub fn folder_paths(&self) -> &PathList {
        self.worktree_paths.folder_path_list()
    }
    pub fn main_worktree_paths(&self) -> &PathList {
        self.worktree_paths.main_worktree_path_list()
    }

    pub fn references_folder_path(&self, path: &Path) -> bool {
        self.folder_paths()
            .paths()
            .iter()
            .any(|folder_path| folder_path.as_path() == path)
    }

    pub fn matches_remote_connection(
        &self,
        remote_connection: Option<&RemoteConnectionOptions>,
    ) -> bool {
        self.remote_connection.as_ref().map(|o| o.identity())
            == remote_connection.map(|o| o.identity())
    }
}

/// Derives worktree display info from a thread's stored path list.
///
/// For each path in the thread's `folder_paths`, produces a
/// [`ThreadItemWorktreeInfo`] with a short display name, full path, and whether
/// the worktree is the main checkout or a linked git worktree. When
/// multiple main paths exist and a linked worktree's short name alone
/// wouldn't identify which main project it belongs to, the main project
/// name is prefixed for disambiguation (e.g. `project:feature`).
pub fn worktree_info_from_thread_paths<S: std::hash::BuildHasher>(
    worktree_paths: &WorktreePaths,
    branch_names: &std::collections::HashMap<PathBuf, SharedString, S>,
) -> Vec<ThreadItemWorktreeInfo> {
    let mut infos: Vec<ThreadItemWorktreeInfo> = Vec::new();
    let mut linked_short_names: Vec<(SharedString, SharedString)> = Vec::new();
    let mut unique_main_count = HashSet::default();

    for (main_path, folder_path) in worktree_paths.ordered_pairs() {
        unique_main_count.insert(main_path.clone());
        let is_linked = main_path != folder_path;

        if is_linked {
            let short_name = worktree_paths
                .delta_clone(folder_path)
                .and_then(|clone| delta_checkout_short_name(clone, folder_path, PathStyle::local()))
                .or_else(|| linked_worktree_short_name(main_path, folder_path, PathStyle::local()))
                .unwrap_or_default();
            let project_name = main_path
                .file_name()
                .map(|n| SharedString::from(n.to_string_lossy().to_string()))
                .unwrap_or_default();
            linked_short_names.push((short_name.clone(), project_name));
            infos.push(ThreadItemWorktreeInfo {
                worktree_name: Some(short_name),
                full_path: SharedString::from(folder_path.display().to_string()),
                highlight_positions: Vec::new(),
                kind: WorktreeKind::Linked,
                branch_name: branch_names.get(folder_path).cloned(),
            });
        } else {
            let Some(name) = folder_path.file_name() else {
                continue;
            };
            infos.push(ThreadItemWorktreeInfo {
                worktree_name: Some(SharedString::from(name.to_string_lossy().to_string())),
                full_path: SharedString::from(folder_path.display().to_string()),
                highlight_positions: Vec::new(),
                kind: WorktreeKind::Main,
                branch_name: branch_names.get(folder_path).cloned(),
            });
        }
    }

    // When the group has multiple main worktree paths and the thread's
    // folder paths don't all share the same short name, prefix each
    // linked worktree chip with its main project name so the user knows
    // which project it belongs to.
    let all_same_name = infos.len() > 1
        && infos
            .iter()
            .all(|i| i.worktree_name == infos[0].worktree_name);

    if unique_main_count.len() > 1 && !all_same_name {
        for (info, (_short_name, project_name)) in infos
            .iter_mut()
            .filter(|i| i.kind == WorktreeKind::Linked)
            .zip(linked_short_names.iter())
        {
            if let Some(name) = &info.worktree_name {
                info.worktree_name = Some(SharedString::from(format!("{}:{}", project_name, name)));
            }
        }
    }

    infos
}

impl From<&ThreadMetadata> for acp_thread::AgentSessionInfo {
    fn from(meta: &ThreadMetadata) -> Self {
        let session_id = meta
            .session_id
            .clone()
            .unwrap_or_else(|| acp::SessionId::new(meta.thread_id.0.to_string()));
        Self {
            session_id,
            work_dirs: Some(meta.folder_paths().clone()),
            title: meta.title(),
            updated_at: Some(meta.updated_at),
            created_at: meta.created_at,
            meta: None,
        }
    }
}

/// Record of a git worktree that was archived (deleted from disk) when its
/// last thread was archived.
pub struct ArchivedGitWorktree {
    /// Auto-incrementing primary key.
    pub id: i64,
    /// Absolute path to the directory of the worktree before it was deleted.
    /// Used when restoring, to put the recreated worktree back where it was.
    /// If the path already exists on disk, the worktree is assumed to be
    /// already restored and is used as-is.
    pub worktree_path: PathBuf,
    /// Absolute path of the main repository ("main worktree") that owned this worktree.
    /// Used when restoring, to reattach the recreated worktree to the correct main repo.
    /// If the main repo isn't found on disk, unarchiving fails because we only store
    /// commit hashes, and without the actual git repo being available, we can't restore
    /// the files.
    pub main_repo_path: PathBuf,
    /// Branch that was checked out in the worktree at archive time. `None` if
    /// the worktree was in detached HEAD state, which isn't supported in Zed, but
    /// could happen if the user made a detached one outside of Zed.
    /// On restore, we try to switch to this branch. If that fails (e.g. it's
    /// checked out elsewhere), we auto-generate a new one.
    pub branch_name: Option<String>,
    /// SHA of the WIP commit that captures files that were staged (but not yet
    /// committed) at the time of archiving. This commit can be empty if the
    /// user had no staged files at the time. It sits directly on top of whatever
    /// the user's last actual commit was.
    pub staged_commit_hash: String,
    /// SHA of the WIP commit that captures files that were unstaged (including
    /// untracked) at the time of archiving. This commit can be empty if the user
    /// had no unstaged files at the time. It sits on top of `staged_commit_hash`.
    /// After doing `git reset` past both of these commits, we're back in the state
    /// we had before archiving, including what was staged, what was unstaged, and
    /// what was committed.
    pub unstaged_commit_hash: String,
    /// SHA of the commit that HEAD pointed at before we created the two WIP
    /// commits during archival. After resetting past the WIP commits during
    /// restore, HEAD should land back on this commit. It also serves as a
    /// pre-restore sanity check (abort if this commit no longer exists in the
    /// repo) and as a fallback target if the WIP resets fail.
    pub original_commit_hash: String,
}

/// The store holds all metadata needed to show threads in the sidebar/the archive.
///
/// Listens to ConversationView events and updates metadata when the root thread changes.
pub struct ThreadMetadataStore {
    pub(crate) db: ThreadMetadataDb,
    threads: HashMap<ThreadId, ThreadMetadata>,
    threads_by_paths: HashMap<PathList, HashSet<ThreadId>>,
    threads_by_main_paths: HashMap<PathList, HashSet<ThreadId>>,
    threads_by_session: HashMap<acp::SessionId, ThreadId>,
    merged_thread_ids: HashMap<ThreadId, ThreadId>,
    reload_task: Option<Shared<Task<()>>>,
    is_loaded: bool,
    conversation_subscriptions: HashMap<gpui::EntityId, Subscription>,
    conversation_views: HashMap<gpui::EntityId, gpui::WeakEntity<crate::ConversationView>>,
    /// Threads whose agent reports when their sessions were last active, in
    /// its session list. Zed doesn't stamp them: loading a thread, or entries
    /// the agent replays into it, would make it look active now.
    times_from_agent: HashSet<ThreadId>,
    ephemeral_drafts: HashSet<ThreadId>,
    pending_thread_ops_tx: async_channel::Sender<DbOperation>,
    title_edits: HashMap<ThreadId, ThreadTitleEdit>,
    title_writes: HashMap<ThreadId, Rc<futures::lock::Mutex<()>>>,
    in_flight_archives: HashMap<ThreadId, (Task<()>, async_channel::Sender<()>)>,
    _db_operations_task: Task<()>,
}

struct ThreadTitleEdit {
    editor: gpui::AnyWeakEntity,
    // A previous rename can be acknowledged while its replacement is still being typed.
    previous_override: Option<SharedString>,
}

#[derive(Debug, PartialEq)]
enum DbOperation {
    Upsert(ThreadMetadata),
    Import(ThreadMetadata),
    Delete(ThreadId),
    PruneEmptyDraft(
        ThreadId,
        Option<ThreadMetadata>,
        bool,
        Option<WeakEntity<crate::ConversationView>>,
    ),
}

/// Override for the test DB name used by `ThreadMetadataStore::init_global`.
/// When set as a GPUI global, `init_global` uses this name instead of
/// deriving one from the thread name. This prevents data from leaking
/// across proptest cases that share a thread name.
#[cfg(any(test, feature = "test-support"))]
pub struct TestMetadataDbName(pub String);
#[cfg(any(test, feature = "test-support"))]
impl gpui::Global for TestMetadataDbName {}

#[cfg(any(test, feature = "test-support"))]
impl TestMetadataDbName {
    pub fn global(cx: &App) -> String {
        cx.try_global::<Self>()
            .map(|g| g.0.clone())
            .unwrap_or_else(|| {
                let thread = std::thread::current();
                let test_name = thread.name().unwrap_or("unknown_test");
                format!("THREAD_METADATA_DB_{}", test_name)
            })
    }
}

impl ThreadMetadataStore {
    #[cfg(not(any(test, feature = "test-support")))]
    pub fn init_global(cx: &mut App) {
        if cx.has_global::<Self>() {
            return;
        }

        let db = ThreadMetadataDb::global(cx);
        let thread_store = cx.new(|cx| Self::new(db, cx));
        cx.set_global(GlobalThreadMetadataStore(thread_store));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn init_global(cx: &mut App) {
        let db_name = TestMetadataDbName::global(cx);
        let db = gpui::block_on(db::open_test_db::<ThreadMetadataDb>(&db_name));
        gpui::block_on(db.write(|conn| {
            conn.exec("CREATE TABLE IF NOT EXISTS kv_store(key TEXT PRIMARY KEY, value TEXT NOT NULL)")?()?;
            conn.exec("CREATE TABLE IF NOT EXISTS scoped_kv_store(namespace TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(namespace, key))")?()
        })).expect("test KVP tables should initialize");
        let thread_store = cx.new(|cx| Self::new(ThreadMetadataDb(db), cx));
        cx.set_global(GlobalThreadMetadataStore(thread_store));
    }

    pub fn try_global(cx: &App) -> Option<Entity<Self>> {
        cx.try_global::<GlobalThreadMetadataStore>()
            .map(|store| store.0.clone())
    }

    pub fn global(cx: &App) -> Entity<Self> {
        cx.global::<GlobalThreadMetadataStore>().0.clone()
    }

    pub fn is_empty(&self) -> bool {
        self.threads.is_empty()
    }

    /// Returns all thread IDs.
    pub fn entry_ids(&self) -> impl Iterator<Item = ThreadId> + '_ {
        self.threads.keys().copied()
    }

    /// Returns the metadata for a specific thread, if it exists.
    pub fn entry(&self, thread_id: ThreadId) -> Option<&ThreadMetadata> {
        self.threads.get(&self.resolve_thread_id(thread_id))
    }

    pub(crate) fn resolve_thread_id(&self, thread_id: ThreadId) -> ThreadId {
        self.merged_thread_ids
            .get(&thread_id)
            .copied()
            .unwrap_or(thread_id)
    }

    /// Returns the metadata for a thread identified by its ACP session ID.
    pub fn entry_by_session(&self, session_id: &acp::SessionId) -> Option<&ThreadMetadata> {
        let thread_id = self.threads_by_session.get(session_id)?;
        self.threads.get(thread_id)
    }

    /// Returns all threads.
    pub fn entries(&self) -> impl Iterator<Item = &ThreadMetadata> + '_ {
        self.threads.values()
    }

    pub(crate) fn refresh_missing_from_db(&mut self, cx: &mut Context<Self>) -> anyhow::Result<()> {
        let mut changed = false;
        for row in self.db.list()? {
            if !self.threads.contains_key(&row.thread_id)
                && !self.threads.values().any(|existing| {
                    row.session_id.is_some()
                        && existing.session_id == row.session_id
                        && existing.agent_id == row.agent_id
                        && existing
                            .remote_connection
                            .as_ref()
                            .map(|remote| remote::remote_connection_persistence_key(remote))
                            == row
                                .remote_connection
                                .as_ref()
                                .map(|remote| remote::remote_connection_persistence_key(remote))
                })
            {
                self.cache_thread_metadata(row);
                changed = true;
            }
        }
        if changed {
            cx.notify();
        }
        Ok(())
    }

    pub fn reload_task(&self) -> Shared<Task<()>> {
        self.reload_task
            .clone()
            .unwrap_or_else(|| Task::ready(()).shared())
    }

    pub fn is_loaded(&self) -> bool {
        self.is_loaded
    }

    /// Returns all archived threads.
    pub fn archived_entries(&self) -> impl Iterator<Item = &ThreadMetadata> + '_ {
        self.entries().filter(|t| t.archived)
    }

    /// Returns all threads for the given path list and remote connection,
    /// excluding archived threads.
    ///
    /// When `remote_connection` is `Some`, only threads whose persisted
    /// `remote_connection` matches by normalized identity are returned.
    /// When `None`, only local (non-remote) threads are returned.
    pub fn entries_for_path<'a>(
        &'a self,
        path_list: &PathList,
        remote_connection: Option<&'a RemoteConnectionOptions>,
    ) -> impl Iterator<Item = &'a ThreadMetadata> + 'a {
        self.threads_by_paths
            .get(path_list)
            .into_iter()
            .flatten()
            .filter_map(|s| self.threads.get(s))
            .filter(|s| !s.archived)
            .filter(move |s| s.matches_remote_connection(remote_connection))
    }

    /// Returns threads whose `main_worktree_paths` matches the given path list
    /// and remote connection, excluding archived threads. This finds threads
    /// that were opened in a linked worktree but are associated with the given
    /// main worktree.
    ///
    /// When `remote_connection` is `Some`, only threads whose persisted
    /// `remote_connection` matches by normalized identity are returned.
    /// When `None`, only local (non-remote) threads are returned.
    pub fn entries_for_main_worktree_path<'a>(
        &'a self,
        path_list: &PathList,
        remote_connection: Option<&'a RemoteConnectionOptions>,
    ) -> impl Iterator<Item = &'a ThreadMetadata> + 'a {
        self.threads_by_main_paths
            .get(path_list)
            .into_iter()
            .flatten()
            .filter_map(|s| self.threads.get(s))
            .filter(|s| !s.archived)
            .filter(move |s| s.matches_remote_connection(remote_connection))
    }

    pub(crate) fn reload(&mut self, cx: &mut Context<Self>) -> Shared<Task<()>> {
        let db = self.db.clone();
        self.reload_task.take();

        let list_task = cx.background_spawn(async move {
            db.ensure_session_identity().await?;
            Ok::<_, anyhow::Error>((
                db.list().context("Failed to fetch sidebar metadata")?,
                db.list_aliases()?,
            ))
        });

        let reload_task = cx
            .spawn(async move |this, cx| {
                let Some((rows, aliases)) = list_task.await.log_err() else {
                    return;
                };

                this.update(cx, |this, cx| {
                    let ephemeral = this
                        .ephemeral_drafts
                        .iter()
                        .filter_map(|id| this.threads.get(id).cloned())
                        .collect::<Vec<_>>();
                    this.threads.clear();
                    this.threads_by_paths.clear();
                    this.threads_by_main_paths.clear();
                    this.threads_by_session.clear();
                    this.merged_thread_ids.extend(aliases);

                    for row in rows {
                        if row.session_id.is_some() {
                            this.ephemeral_drafts.remove(&row.thread_id);
                        }
                        this.cache_thread_metadata(row);
                    }
                    this.is_loaded = true;

                    for row in ephemeral {
                        if !this.threads.contains_key(&row.thread_id) {
                            this.cache_thread_metadata(row);
                        }
                    }

                    this.remap_live_views(cx);
                    if let Some(protected) = crate::agent_panel::protected_draft_ids(cx).log_err() {
                        let obsolete = this
                            .entries()
                            .filter(|thread| !this.ephemeral_drafts.contains(&thread.thread_id))
                            .filter(|thread| thread.session_id.is_none())
                            .filter(|thread| !protected.contains(&thread.thread_id))
                            .filter(|thread| {
                                !crate::draft_prompt_store::has_saved_prompt(thread.thread_id, cx)
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        for candidate in obsolete {
                            this.pending_thread_ops_tx
                                .try_send(DbOperation::PruneEmptyDraft(
                                    candidate.thread_id,
                                    Some(candidate),
                                    true,
                                    None,
                                ))
                                .log_err();
                        }
                    }

                    cx.notify();
                })
                .ok();
            })
            .shared();
        self.reload_task = Some(reload_task.clone());
        reload_task
    }

    pub fn save_all(&mut self, metadata: Vec<ThreadMetadata>, cx: &mut Context<Self>) {
        for metadata in metadata {
            self.save_internal(metadata);
        }
        cx.notify();
    }

    pub fn save(&mut self, metadata: ThreadMetadata, cx: &mut Context<Self>) {
        self.save_internal(metadata);
        cx.notify();
    }

    pub fn edit_title(
        &mut self,
        thread_id: ThreadId,
        editor: &Entity<editor::Editor>,
        cx: &mut Context<Self>,
    ) {
        let Some(metadata) = self.entry(thread_id) else {
            return;
        };
        let previous_override = metadata.title_override.clone();
        let title = editor.read(cx).text(cx);
        self.title_edits
            .retain(|_, edit| edit.editor.is_upgradable());
        let editor = gpui::AnyWeakEntity::from(editor.downgrade());
        self.title_edits
            .entry(thread_id)
            .and_modify(|edit| edit.editor = editor.clone())
            .or_insert(ThreadTitleEdit {
                editor,
                previous_override,
            });
        if title.is_empty() {
            cx.emit(ThreadTitleChanged {
                thread_id,
                stored_title: None,
            });
        } else {
            self.set_title_override(thread_id, title.into(), cx);
        }
    }

    pub(crate) fn is_editing_title(
        &self,
        thread_id: ThreadId,
        editor: &Entity<editor::Editor>,
    ) -> bool {
        self.title_edits
            .get(&thread_id)
            .is_some_and(|edit| edit.editor.entity_id() == editor.entity_id())
    }

    pub fn finish_title_edit(
        &mut self,
        thread_id: ThreadId,
        editor: &Entity<editor::Editor>,
        cx: &mut Context<Self>,
    ) -> Option<SharedString> {
        if !self.is_editing_title(thread_id, editor) {
            return None;
        }
        let edit = self.title_edits.remove(&thread_id)?;
        let title = editor.read(cx).text(cx);
        if title.is_empty() {
            self.replace_title_override(thread_id, edit.previous_override, cx);
            return None;
        }
        self.entry(thread_id)?
            .title_override
            .clone()
            .filter(|current| current.as_ref() == title)
    }

    pub(crate) fn save_import(&mut self, metadata: ThreadMetadata, cx: &mut Context<Self>) {
        self.save_internal_with_kind(metadata, true);
        cx.notify();
    }

    /// Set or clear the user-supplied title for a thread.
    pub fn set_title_override(
        &mut self,
        thread_id: ThreadId,
        title: SharedString,
        cx: &mut Context<Self>,
    ) {
        self.replace_title_override(thread_id, Some(title), cx);
    }

    fn replace_title_override(
        &mut self,
        thread_id: ThreadId,
        title_override: Option<SharedString>,
        cx: &mut Context<Self>,
    ) {
        let Some(existing) = self.entry(thread_id) else {
            return;
        };
        if existing.title_override != title_override {
            let metadata = ThreadMetadata {
                title_override,
                ..existing.clone()
            };
            self.save(metadata, cx);
        }
        cx.emit(ThreadTitleChanged {
            thread_id,
            stored_title: None,
        });
    }

    pub fn sync_session_title(
        &mut self,
        thread_id: ThreadId,
        session_id: acp::SessionId,
        title: SharedString,
        connection: impl Future<Output = Result<AgentConnectedState, acp_thread::LoadError>> + 'static,
        cx: &mut Context<Self>,
    ) -> Task<anyhow::Result<()>> {
        // Two editors can rename the same session while the first write is still in flight.
        self.title_writes
            .retain(|_, lock| Rc::strong_count(lock) > 1);
        let lock = self.title_writes.entry(thread_id).or_default().clone();
        cx.spawn(async move |store, cx| {
            let _guard = lock.lock().await;
            let is_current = |store: &Self, metadata: &ThreadMetadata| {
                let committed_override = store
                    .title_edits
                    .get(&thread_id)
                    .filter(|edit| edit.editor.is_upgradable())
                    .map_or(&metadata.title_override, |edit| &edit.previous_override);
                committed_override.as_ref() == Some(&title)
                    && metadata
                        .session_id
                        .as_ref()
                        .is_none_or(|id| id == &session_id)
            };
            let connection = connection.await;
            let request = store.update(cx, |store, cx| -> anyhow::Result<_> {
                if !store
                    .entry(thread_id)
                    .is_some_and(|metadata| is_current(store, metadata))
                {
                    return Ok(None);
                }
                let state = connection.map_err(|error| {
                    anyhow::anyhow!("Title saved in Zed. Could not connect to the agent: {error}")
                })?;
                Ok(state.connection.set_title(&session_id, title.clone(), cx))
            })??;
            let Some(request) = request else {
                return Ok(());
            };
            let result = request.await;
            store.update(cx, |store, cx| {
                let Some(mut metadata) = store
                    .entry(thread_id)
                    .filter(|metadata| is_current(store, metadata))
                    .cloned()
                else {
                    return Ok(());
                };
                let stored_title = result.map_err(|error| {
                    anyhow::anyhow!("Title saved in Zed. The agent could not save it: {error:#}")
                })?;
                metadata.title = Some(stored_title.clone());
                if let Some(edit) = store
                    .title_edits
                    .get_mut(&thread_id)
                    .filter(|edit| edit.editor.is_upgradable())
                {
                    edit.previous_override = None;
                } else {
                    metadata.title_override = None;
                }
                store.save(metadata, cx);
                cx.emit(ThreadTitleChanged {
                    thread_id,
                    stored_title: Some(stored_title),
                });
                Ok(())
            })?
        })
    }

    pub fn set_generated_title(
        &mut self,
        thread_id: ThreadId,
        title: SharedString,
        cx: &mut Context<Self>,
    ) {
        let Some(existing) = self.entry(thread_id) else {
            return;
        };
        if existing.title.as_ref() == Some(&title) && existing.title_override.is_none() {
            return;
        }
        let metadata = ThreadMetadata {
            title: Some(title),
            title_override: None,
            ..existing.clone()
        };
        self.save(metadata, cx);
    }

    fn save_internal(&mut self, metadata: ThreadMetadata) {
        self.save_internal_with_kind(metadata, false);
    }

    fn save_internal_with_kind(&mut self, metadata: ThreadMetadata, imported: bool) {
        let mut original = self
            .merged_thread_ids
            .contains_key(&metadata.thread_id)
            .then(|| metadata.clone());
        if self
            .merged_thread_ids
            .get(&metadata.thread_id)
            .is_some_and(|canonical| !self.threads.contains_key(canonical))
        {
            return;
        }
        let mut metadata = if let Some(canonical) = self.merged_thread_ids.get(&metadata.thread_id)
            && let Some(existing) = self.threads.get(canonical)
        {
            let mut merged = existing.clone();
            merged.merge_session_state(&metadata);
            merged
        } else {
            metadata
        };
        if metadata.session_id.is_none()
            && let Some(existing) = self.threads.get(&metadata.thread_id)
            && existing.session_id.is_some()
        {
            if original.is_none() {
                original = Some(metadata.clone());
            }
            metadata.session_id = existing.session_id.clone();
            metadata.archived = existing.archived;
        }
        if let Some(thread) = self.threads.get(&metadata.thread_id) {
            if thread.session_id != metadata.session_id
                && let Some(old_session) = thread.session_id.as_ref()
                && self.threads_by_session.get(old_session) == Some(&metadata.thread_id)
            {
                if let Some(other) = self.threads.values().find(|other| {
                    other.thread_id != metadata.thread_id
                        && other.session_id.as_ref() == Some(old_session)
                }) {
                    self.threads_by_session
                        .insert(old_session.clone(), other.thread_id);
                } else {
                    self.threads_by_session.remove(old_session);
                }
            }
            if thread.folder_paths() != metadata.folder_paths() {
                if let Some(thread_ids) = self.threads_by_paths.get_mut(thread.folder_paths()) {
                    thread_ids.remove(&metadata.thread_id);
                }
            }
            if thread.main_worktree_paths() != metadata.main_worktree_paths()
                && !thread.main_worktree_paths().is_empty()
            {
                if let Some(thread_ids) = self
                    .threads_by_main_paths
                    .get_mut(thread.main_worktree_paths())
                {
                    thread_ids.remove(&metadata.thread_id);
                }
            }
        }

        self.cache_thread_metadata(metadata.clone());
        let metadata = original.unwrap_or(metadata);
        self.enqueue_metadata(metadata, imported);
    }

    fn enqueue_metadata(&mut self, metadata: ThreadMetadata, imported: bool) {
        let id = self.resolve_thread_id(metadata.thread_id);
        if self.ephemeral_drafts.contains(&id) {
            if metadata.session_id.is_none() {
                return;
            }
            self.ephemeral_drafts.remove(&id);
        }
        let operation = if imported {
            DbOperation::Import(metadata)
        } else {
            DbOperation::Upsert(metadata)
        };
        self.pending_thread_ops_tx.try_send(operation).log_err();
    }

    fn cache_thread_metadata(&mut self, metadata: ThreadMetadata) {
        // Drafts may not have a session_id yet; only index by session
        // when one is present.
        if let Some(session_id) = metadata.session_id.as_ref() {
            self.threads_by_session
                .insert(session_id.clone(), metadata.thread_id);
        }

        self.threads.insert(metadata.thread_id, metadata.clone());

        self.threads_by_paths
            .entry(metadata.folder_paths().clone())
            .or_default()
            .insert(metadata.thread_id);

        if !metadata.main_worktree_paths().is_empty() {
            self.threads_by_main_paths
                .entry(metadata.main_worktree_paths().clone())
                .or_default()
                .insert(metadata.thread_id);
        }
    }

    fn reconcile_merged_thread(
        &mut self,
        old: ThreadId,
        canonical: ThreadMetadata,
        imported: bool,
        submitted_archived: bool,
        cx: &mut Context<Self>,
    ) {
        let canonical_id = canonical.thread_id;
        if old == canonical_id
            && !imported
            && !self
                .threads
                .get(&old)
                .is_some_and(|local| local.session_id.is_none() && canonical.session_id.is_some())
        {
            return;
        }
        if old != canonical_id {
            for target in self.merged_thread_ids.values_mut() {
                if *target == old {
                    *target = canonical_id;
                }
            }
            self.merged_thread_ids.insert(old, canonical_id);
        }
        let old_metadata = self.threads.remove(&old);
        let metadata = if old == canonical_id {
            if let Some(mut local) = old_metadata {
                let archived = local.archived;
                local.merge_session_state(&canonical);
                if imported {
                    local.title_override = canonical.title_override.clone();
                    local.interacted_at = canonical.interacted_at;
                    local.archived = canonical.archived;
                } else if archived == submitted_archived {
                    local.archived = canonical.archived;
                } else {
                    local.archived = archived;
                }
                local
            } else {
                canonical
            }
        } else {
            let mut metadata = self.threads.remove(&canonical_id).unwrap_or(canonical);
            if let Some(old_metadata) = old_metadata {
                metadata.merge_session_state(&old_metadata);
            }
            metadata
        };
        if self.times_from_agent.remove(&old) {
            self.times_from_agent.insert(canonical_id);
        }
        self.threads.insert(canonical_id, metadata);
        self.threads_by_paths.clear();
        self.threads_by_main_paths.clear();
        self.threads_by_session.clear();
        let rows = self.threads.values().cloned().collect::<Vec<_>>();
        for row in rows {
            self.cache_thread_metadata(row);
        }
        self.remap_live_views(cx);
        cx.notify();
    }

    fn remap_live_views(&mut self, cx: &mut Context<Self>) {
        for view in self
            .conversation_views
            .values()
            .filter_map(|view| view.upgrade())
        {
            let current = view.read(cx).thread_id;
            let canonical = self.resolve_thread_id(current);
            if current != canonical {
                view.update(cx, |view, cx| {
                    view.thread_id = canonical;
                    cx.notify();
                });
            }
        }
    }

    pub fn update_working_directories(
        &mut self,
        thread_id: ThreadId,
        work_dirs: PathList,
        cx: &mut Context<Self>,
    ) {
        if let Some(thread) = self.threads.get(&thread_id) {
            debug_assert!(
                !thread.archived,
                "update_working_directories called on archived thread"
            );
            self.save_internal(ThreadMetadata {
                worktree_paths: WorktreePaths::from_path_lists(
                    thread.main_worktree_paths().clone(),
                    work_dirs.clone(),
                )
                .unwrap_or_else(|_| WorktreePaths::from_folder_paths(&work_dirs))
                .with_delta_clones(thread.worktree_paths.delta_clones().clone()),
                ..thread.clone()
            });
            cx.notify();
        }
    }

    pub fn update_worktree_paths(
        &mut self,
        thread_ids: &[ThreadId],
        worktree_paths: WorktreePaths,
        cx: &mut Context<Self>,
    ) {
        let mut changed = false;
        for &thread_id in thread_ids {
            let Some(thread) = self.threads.get(&thread_id) else {
                continue;
            };
            if thread.worktree_paths == worktree_paths {
                continue;
            }
            // Don't overwrite paths for archived threads — the
            // project may no longer include the worktree that was
            // removed during the archive flow.
            if thread.archived {
                continue;
            }
            self.save_internal(ThreadMetadata {
                worktree_paths: worktree_paths.clone(),
                ..thread.clone()
            });
            changed = true;
        }
        if changed {
            cx.notify();
        }
    }

    /// Sets whether the thread's agent reports when its session was last active,
    /// so that Zed leaves the thread's `updated_at` to it.
    pub fn set_time_from_agent(&mut self, thread_id: ThreadId, from_agent: bool) {
        if from_agent {
            self.times_from_agent.insert(thread_id);
        } else {
            self.times_from_agent.remove(&thread_id);
        }
    }

    pub fn update_interacted_at(
        &mut self,
        thread_id: &ThreadId,
        time: DateTime<Utc>,
        cx: &mut Context<Self>,
    ) {
        if let Some(thread) = self.threads.get(thread_id) {
            self.save_internal(ThreadMetadata {
                interacted_at: Some(time),
                ..thread.clone()
            });
            cx.notify();
        };
    }

    pub fn archive(
        &mut self,
        thread_id: ThreadId,
        archive_job: Option<(Task<()>, async_channel::Sender<()>)>,
        cx: &mut Context<Self>,
    ) {
        let thread_id = self.resolve_thread_id(thread_id);
        self.update_archived(thread_id, true, cx);

        if let Some(job) = archive_job {
            self.in_flight_archives.insert(thread_id, job);
        }

        cx.emit(ThreadMetadataStoreEvent::ThreadArchived(thread_id));
    }

    pub fn unarchive(&mut self, thread_id: ThreadId, cx: &mut Context<Self>) {
        let thread_id = self.resolve_thread_id(thread_id);
        self.update_archived(thread_id, false, cx);
        // Dropping the Sender triggers cancellation in the background task.
        self.in_flight_archives.remove(&thread_id);
    }

    pub fn cleanup_completed_archive(&mut self, thread_id: ThreadId) {
        self.in_flight_archives.remove(&thread_id);
        let canonical = self.resolve_thread_id(thread_id);
        if canonical != thread_id {
            self.in_flight_archives.remove(&canonical);
        }
    }

    pub fn path_is_referenced_by_unarchived_threads_matching(
        &self,
        thread_id: Option<ThreadId>,
        path: &Path,
        remote_connection: Option<&RemoteConnectionOptions>,
        matches: impl Fn(&ThreadMetadata) -> bool,
    ) -> bool {
        self.entries().any(|thread| {
            Some(thread.thread_id) != thread_id
                && !thread.archived
                && thread.matches_remote_connection(remote_connection)
                && thread.references_folder_path(path)
                && matches(thread)
        })
    }

    /// Updates a thread's `folder_paths` after an archived worktree has been
    /// restored to disk. The restored worktree may land at a different path
    /// than it had before archival, so each `(old_path, new_path)` pair in
    /// `path_replacements` is applied to the thread's stored folder paths.
    pub fn update_restored_worktree_paths(
        &mut self,
        thread_id: ThreadId,
        path_replacements: &[(PathBuf, PathBuf)],
        cx: &mut Context<Self>,
    ) {
        if let Some(thread) = self.threads.get(&thread_id).cloned() {
            let mut paths: Vec<PathBuf> = thread.folder_paths().paths().to_vec();
            for (old_path, new_path) in path_replacements {
                if let Some(pos) = paths.iter().position(|p| p == old_path) {
                    paths[pos] = new_path.clone();
                }
            }
            let new_folder_paths = PathList::new(&paths);
            self.save_internal(ThreadMetadata {
                worktree_paths: WorktreePaths::from_path_lists(
                    thread.main_worktree_paths().clone(),
                    new_folder_paths.clone(),
                )
                .unwrap_or_else(|_| WorktreePaths::from_folder_paths(&new_folder_paths))
                .with_delta_clones(thread.worktree_paths.delta_clones().clone()),
                ..thread
            });
            cx.notify();
        }
    }

    pub fn complete_worktree_restore(
        &mut self,
        thread_id: ThreadId,
        path_replacements: &[(PathBuf, PathBuf)],
        cx: &mut Context<Self>,
    ) {
        if let Some(thread) = self.threads.get(&thread_id).cloned() {
            let mut paths: Vec<PathBuf> = thread.folder_paths().paths().to_vec();
            for (old_path, new_path) in path_replacements {
                for path in &mut paths {
                    if path == old_path {
                        *path = new_path.clone();
                    }
                }
            }
            let new_folder_paths = PathList::new(&paths);
            self.save_internal(ThreadMetadata {
                worktree_paths: WorktreePaths::from_path_lists(
                    thread.main_worktree_paths().clone(),
                    new_folder_paths.clone(),
                )
                .unwrap_or_else(|_| WorktreePaths::from_folder_paths(&new_folder_paths))
                .with_delta_clones(thread.worktree_paths.delta_clones().clone()),
                ..thread
            });
            cx.notify();
        }
    }

    /// Apply a mutation to the worktree paths of all threads whose current
    /// `folder_paths` matches `current_folder_paths`, then re-index.
    /// When `remote_connection` is provided, only threads with a matching
    /// remote connection are affected.
    pub fn change_worktree_paths(
        &mut self,
        current_folder_paths: &PathList,
        remote_connection: Option<&RemoteConnectionOptions>,
        mutate: impl Fn(&mut WorktreePaths),
        cx: &mut Context<Self>,
    ) {
        let thread_ids: Vec<_> = self
            .threads_by_paths
            .get(current_folder_paths)
            .into_iter()
            .flatten()
            .filter(|id| {
                self.threads
                    .get(id)
                    .is_some_and(|t| !t.archived && t.matches_remote_connection(remote_connection))
            })
            .copied()
            .collect();

        self.mutate_thread_paths(&thread_ids, mutate, cx);
    }

    fn mutate_thread_paths(
        &mut self,
        thread_ids: &[ThreadId],
        mutate: impl Fn(&mut WorktreePaths),
        cx: &mut Context<Self>,
    ) {
        if thread_ids.is_empty() {
            return;
        }

        let mut changed = false;
        for thread_id in thread_ids {
            if let Some(thread) = self.threads.get_mut(thread_id) {
                let mut worktree_paths = thread.worktree_paths.clone();
                mutate(&mut worktree_paths);
                if worktree_paths == thread.worktree_paths {
                    continue;
                }
                changed = true;

                if let Some(ids) = self
                    .threads_by_main_paths
                    .get_mut(thread.main_worktree_paths())
                {
                    ids.remove(thread_id);
                }
                if let Some(ids) = self.threads_by_paths.get_mut(thread.folder_paths()) {
                    ids.remove(thread_id);
                }

                thread.worktree_paths = worktree_paths;

                self.threads_by_main_paths
                    .entry(thread.main_worktree_paths().clone())
                    .or_default()
                    .insert(*thread_id);
                self.threads_by_paths
                    .entry(thread.folder_paths().clone())
                    .or_default()
                    .insert(*thread_id);

                let metadata = thread.clone();
                self.enqueue_metadata(metadata, false);
            }
        }

        if changed {
            cx.notify();
        }
    }

    pub fn create_archived_worktree(
        &self,
        worktree_path: String,
        main_repo_path: String,
        branch_name: Option<String>,
        staged_commit_hash: String,
        unstaged_commit_hash: String,
        original_commit_hash: String,
        cx: &App,
    ) -> Task<anyhow::Result<i64>> {
        let db = self.db.clone();
        cx.background_spawn(async move {
            db.create_archived_worktree(
                worktree_path,
                main_repo_path,
                branch_name,
                staged_commit_hash,
                unstaged_commit_hash,
                original_commit_hash,
            )
            .await
        })
    }

    pub fn link_thread_to_archived_worktree(
        &self,
        thread_id: ThreadId,
        archived_worktree_id: i64,
        cx: &App,
    ) -> Task<anyhow::Result<()>> {
        let db = self.db.clone();
        cx.background_spawn(async move {
            db.link_thread_to_archived_worktree(thread_id, archived_worktree_id)
                .await
        })
    }

    pub fn get_archived_worktrees_for_thread(
        &self,
        thread_id: ThreadId,
        cx: &App,
    ) -> Task<anyhow::Result<Vec<ArchivedGitWorktree>>> {
        let db = self.db.clone();
        cx.background_spawn(async move { db.get_archived_worktrees_for_thread(thread_id).await })
    }

    pub fn delete_archived_worktree(&self, id: i64, cx: &App) -> Task<anyhow::Result<()>> {
        let db = self.db.clone();
        cx.background_spawn(async move { db.delete_archived_worktree(id).await })
    }

    pub fn unlink_thread_from_all_archived_worktrees(
        &self,
        thread_id: ThreadId,
        cx: &App,
    ) -> Task<anyhow::Result<()>> {
        let db = self.db.clone();
        cx.background_spawn(async move {
            db.unlink_thread_from_all_archived_worktrees(thread_id)
                .await
        })
    }

    pub fn is_archived_worktree_referenced(
        &self,
        archived_worktree_id: i64,
        cx: &App,
    ) -> Task<anyhow::Result<bool>> {
        let db = self.db.clone();
        cx.background_spawn(async move {
            db.is_archived_worktree_referenced(archived_worktree_id)
                .await
        })
    }

    pub fn get_all_archived_branch_names(
        &self,
        cx: &App,
    ) -> Task<anyhow::Result<HashMap<ThreadId, HashMap<PathBuf, String>>>> {
        let db = self.db.clone();
        cx.background_spawn(async move { db.get_all_archived_branch_names() })
    }

    fn update_archived(&mut self, thread_id: ThreadId, archived: bool, cx: &mut Context<Self>) {
        if let Some(thread) = self.threads.get(&thread_id) {
            self.save_internal(ThreadMetadata {
                archived,
                ..thread.clone()
            });
            cx.notify();
        }
    }

    pub fn delete(&mut self, thread_id: ThreadId, cx: &mut Context<Self>) {
        self.delete_metadata(thread_id, cx);
        crate::draft_prompt_store::delete(thread_id, cx).detach_and_log_err(cx);
    }

    fn delete_metadata(&mut self, thread_id: ThreadId, cx: &mut Context<Self>) {
        self.evict_metadata(thread_id);
        self.title_edits.remove(&thread_id);
        self.pending_thread_ops_tx
            .try_send(DbOperation::Delete(thread_id))
            .log_err();
        cx.notify();
    }

    pub(crate) fn prune_empty_draft(
        &mut self,
        thread_id: ThreadId,
        view: Option<WeakEntity<crate::ConversationView>>,
    ) {
        let candidate = self.entry(thread_id).cloned();
        if candidate.as_ref().is_some_and(|thread| !thread.is_draft()) {
            return;
        }
        self.pending_thread_ops_tx
            .try_send(DbOperation::PruneEmptyDraft(
                thread_id, candidate, false, view,
            ))
            .log_err();
    }

    pub fn prune_empty_drafts(&mut self, thread_ids: impl IntoIterator<Item = ThreadId>) {
        for thread_id in thread_ids {
            self.prune_empty_draft(thread_id, None);
        }
    }

    fn evict_metadata(&mut self, thread_id: ThreadId) {
        self.ephemeral_drafts.remove(&thread_id);
        if let Some(thread) = self.threads.get(&thread_id) {
            if let Some(sid) = &thread.session_id
                && self.threads_by_session.get(sid) == Some(&thread_id)
            {
                // Another agent, or the same agent on another machine, may
                // have a thread with the same session id: it keeps the index.
                match self.threads.values().find(|other| {
                    other.thread_id != thread_id && other.session_id.as_ref() == Some(sid)
                }) {
                    Some(other) => {
                        self.threads_by_session.insert(sid.clone(), other.thread_id);
                    }
                    None => {
                        self.threads_by_session.remove(sid);
                    }
                }
            }
            if let Some(thread_ids) = self.threads_by_paths.get_mut(thread.folder_paths()) {
                thread_ids.remove(&thread_id);
            }
            if !thread.main_worktree_paths().is_empty() {
                if let Some(thread_ids) = self
                    .threads_by_main_paths
                    .get_mut(thread.main_worktree_paths())
                {
                    thread_ids.remove(&thread_id);
                }
            }
        }
        self.threads.remove(&thread_id);
        self.times_from_agent.remove(&thread_id);
    }

    fn finish_prune(
        &mut self,
        candidate: &ThreadMetadata,
        protect_panels: bool,
        view: Option<&WeakEntity<crate::ConversationView>>,
        cx: &mut Context<Self>,
    ) {
        if self.entry(candidate.thread_id) == Some(candidate)
            && (!protect_panels
                || crate::agent_panel::protected_draft_ids(cx)
                    .log_err()
                    .is_some_and(|ids| !ids.contains(&candidate.thread_id)))
            && !crate::draft_prompt_store::has_saved_prompt(candidate.thread_id, cx)
            && !view.and_then(|view| view.upgrade()).is_some_and(|view| {
                let view = view.read(cx);
                view.thread_id == candidate.thread_id && view.draft_has_content(cx)
            })
            && !crate::agent_panel::live_draft_has_content(candidate.thread_id, cx)
        {
            self.evict_metadata(candidate.thread_id);
            self.title_edits.remove(&candidate.thread_id);
            cx.notify();
        }
    }

    pub fn unarchived_draft_ids_matching(
        &self,
        matches: impl Fn(&ThreadMetadata) -> bool,
    ) -> Vec<ThreadId> {
        self.entries()
            .filter(|thread| thread.is_draft() && !thread.archived && matches(thread))
            .map(|thread| thread.thread_id)
            .collect()
    }

    pub fn delete_all(
        &mut self,
        thread_ids: impl IntoIterator<Item = ThreadId>,
        cx: &mut Context<Self>,
    ) {
        for thread_id in thread_ids {
            self.delete(thread_id, cx);
        }
    }

    fn new(db: ThreadMetadataDb, cx: &mut Context<Self>) -> Self {
        let weak_store = cx.weak_entity();

        cx.observe_new::<crate::ConversationView>(move |_view, _window, cx| {
            let view_entity = cx.entity();
            let entity_id = view_entity.entity_id();

            cx.on_release({
                let weak_store = weak_store.clone();
                move |_view, cx| {
                    weak_store
                        .update(cx, |store, _cx| {
                            store.conversation_subscriptions.remove(&entity_id);
                            store.conversation_views.remove(&entity_id);
                        })
                        .ok();
                }
            })
            .detach();

            weak_store
                .update(cx, |this, cx| {
                    let subscription = cx.subscribe(&view_entity, Self::handle_conversation_event);
                    this.conversation_subscriptions
                        .insert(entity_id, subscription);
                    this.conversation_views
                        .insert(entity_id, view_entity.downgrade());
                })
                .ok();
        })
        .detach();

        let (tx, rx) = async_channel::unbounded();
        let _db_operations_task = cx.spawn({
            let db = db.clone();
            async move |this, cx| {
                while let Ok(first_update) = rx.recv().await {
                    let mut updates = vec![first_update];
                    while let Ok(update) = rx.try_recv() {
                        updates.push(update);
                    }
                    for operation in updates {
                        match operation {
                            DbOperation::Upsert(metadata) => {
                                let old = metadata.thread_id;
                                let submitted_archived = metadata.archived;
                                if let Some(result) = db.save(metadata).await.log_err() {
                                    this.update(cx, |this, cx| {
                                        if let Some(canonical) = result {
                                            this.reconcile_merged_thread(
                                                old,
                                                canonical,
                                                false,
                                                submitted_archived,
                                                cx,
                                            );
                                        } else {
                                            let _ = this.reload(cx);
                                        }
                                    })
                                    .log_err();
                                }
                            }
                            DbOperation::Import(metadata) => {
                                let old = metadata.thread_id;
                                let submitted_archived = metadata.archived;
                                if let Some(result) = db.save_import(metadata).await.log_err() {
                                    this.update(cx, |this, cx| {
                                        if let Some(canonical) = result {
                                            this.reconcile_merged_thread(
                                                old,
                                                canonical,
                                                true,
                                                submitted_archived,
                                                cx,
                                            );
                                        } else {
                                            let _ = this.reload(cx);
                                        }
                                    })
                                    .log_err();
                                }
                            }
                            DbOperation::Delete(thread_id) => {
                                db.delete(thread_id).await.log_err();
                            }
                            DbOperation::PruneEmptyDraft(
                                thread_id,
                                candidate,
                                protect_panels,
                                view,
                            ) => {
                                let outcome = db
                                    .prune_empty_draft(thread_id, protect_panels)
                                    .await
                                    .log_err();
                                let absent = if outcome == Some(false) {
                                    candidate.as_ref().is_some_and(|candidate| {
                                        candidate.thread_id == thread_id
                                            && db.list().log_err().is_some_and(|rows| {
                                                !rows
                                                    .iter()
                                                    .any(|row| row.thread_id == candidate.thread_id)
                                            })
                                    })
                                } else {
                                    false
                                };
                                if outcome == Some(true) || absent {
                                    if let Some(candidate) = candidate {
                                        this.update(cx, |this, cx| {
                                            if absent
                                                && !this
                                                    .ephemeral_drafts
                                                    .contains(&candidate.thread_id)
                                            {
                                                return;
                                            }
                                            this.finish_prune(
                                                &candidate,
                                                protect_panels,
                                                view.as_ref(),
                                                cx,
                                            );
                                        })
                                        .ok();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        let mut this = Self {
            db,
            threads: HashMap::default(),
            threads_by_paths: HashMap::default(),
            threads_by_main_paths: HashMap::default(),
            threads_by_session: HashMap::default(),
            merged_thread_ids: HashMap::default(),
            reload_task: None,
            is_loaded: false,
            conversation_subscriptions: HashMap::default(),
            conversation_views: HashMap::default(),
            times_from_agent: HashSet::default(),
            ephemeral_drafts: HashSet::default(),
            pending_thread_ops_tx: tx,
            title_edits: HashMap::default(),
            title_writes: HashMap::default(),
            in_flight_archives: HashMap::default(),
            _db_operations_task,
        };
        let _ = this.reload(cx);
        this
    }

    fn handle_conversation_event(
        &mut self,
        conversation_view: Entity<crate::ConversationView>,
        _event: &crate::conversation_view::RootThreadUpdated,
        cx: &mut Context<Self>,
    ) {
        let view = conversation_view.read(cx);
        let thread_id = view.thread_id;
        let Some(thread) = view.root_thread(cx) else {
            return;
        };

        if !thread.read(cx).is_draft_thread()
            || self.entry(thread_id).is_some_and(|entry| !entry.is_draft())
        {
            thread.update(cx, |thread, _| thread.mark_session_bound());
        }

        let view = conversation_view.read(cx);
        let thread_ref = thread.read(cx);
        // Collab-hosted threads don't own their metadata locally.
        if thread_ref.project().read(cx).is_via_collab() {
            return;
        }
        let is_draft = thread_ref.is_draft_thread();
        let has_content = view.draft_has_content(cx)
            || crate::draft_prompt_store::resolved_draft_has_user_content(
                self.resolve_thread_id(thread_id),
                &crate::thread_worktree_archive::all_open_workspaces(cx),
                cx,
            );
        let empty_ephemeral = is_draft && view.is_ephemeral_draft && !has_content;
        let existing_thread = self.entry(thread_id);

        // Draft session IDs may change on reload, so let's not save them until they're valid
        let session_id = if is_draft {
            existing_thread.and_then(|thread| thread.session_id.clone())
        } else {
            Some(thread_ref.session_id().clone())
        };
        let title = thread_ref.title();
        let title_override = existing_thread.and_then(|t| t.title_override.clone());

        let updated_at = match existing_thread {
            Some(existing) if self.times_from_agent.contains(&thread_id) => existing.updated_at,
            _ => Utc::now(),
        };

        let created_at = existing_thread
            .and_then(|t| t.created_at)
            .unwrap_or_else(|| updated_at);

        let interacted_at = existing_thread
            .map(|t| t.interacted_at)
            .unwrap_or(Some(updated_at));

        let agent_id = thread_ref.connection().agent_id();

        // Preserve project-dependent fields for archived threads.
        // The worktree may already have been removed from the
        // project as part of the archive flow, so re-evaluating
        // these from the current project state would yield
        // empty/incorrect results.
        let (worktree_paths, remote_connection) =
            if let Some(existing) = existing_thread.filter(|t| t.archived) {
                (
                    existing.worktree_paths.clone(),
                    existing.remote_connection.clone(),
                )
            } else {
                let project = thread_ref.project().read(cx);
                let worktree_paths = project.worktree_paths(cx);
                let remote_connection = project.remote_connection_options(cx).cloned();

                (worktree_paths, remote_connection)
            };

        // Threads without a folder path (e.g. started in an empty
        // window) are archived by default so they don't get lost,
        // because they won't show up in the sidebar. Users can reload
        // them from the archive.
        let archived = existing_thread
            .map(|t| t.archived)
            .unwrap_or(worktree_paths.is_empty());

        let was_draft = existing_thread.map_or(true, |t| t.is_draft());
        if was_draft && !is_draft {
            // Draft has been promoted: drop its persisted prompt since the
            // promoted thread now owns its prompt state via the native
            // agent's thread database.
            crate::draft_prompt_store::delete(thread_id, cx).detach_and_log_err(cx);
        }

        let metadata = ThreadMetadata {
            thread_id,
            session_id,
            agent_id,
            title,
            title_override,
            created_at: Some(created_at),
            interacted_at,
            updated_at,
            worktree_paths,
            remote_connection,
            archived,
        };

        if empty_ephemeral {
            self.evict_metadata(thread_id);
            self.ephemeral_drafts.insert(thread_id);
            self.cache_thread_metadata(metadata);
            self.pending_thread_ops_tx
                .try_send(DbOperation::PruneEmptyDraft(
                    thread_id,
                    None,
                    false,
                    Some(conversation_view.downgrade()),
                ))
                .log_err();
            cx.notify();
        } else {
            if !is_draft || has_content {
                self.ephemeral_drafts.remove(&thread_id);
            }
            self.save(metadata, cx);
        }
    }
}

impl Global for ThreadMetadataStore {}

#[derive(Clone, Debug)]
pub enum ThreadMetadataStoreEvent {
    ThreadArchived(ThreadId),
}

impl gpui::EventEmitter<ThreadMetadataStoreEvent> for ThreadMetadataStore {}

pub struct ThreadTitleChanged {
    pub thread_id: ThreadId,
    pub stored_title: Option<SharedString>,
}

impl gpui::EventEmitter<ThreadTitleChanged> for ThreadMetadataStore {}

pub(crate) struct ThreadMetadataDb(ThreadSafeConnection);

impl Domain for ThreadMetadataDb {
    const NAME: &str = stringify!(ThreadMetadataDb);

    const MIGRATIONS: &[&str] = &[
        sql!(
            CREATE TABLE IF NOT EXISTS sidebar_threads(
                session_id TEXT PRIMARY KEY,
                agent_id TEXT,
                title TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_at TEXT,
                folder_paths TEXT,
                folder_paths_order TEXT
            ) STRICT;
        ),
        sql!(ALTER TABLE sidebar_threads ADD COLUMN archived INTEGER DEFAULT 0),
        sql!(ALTER TABLE sidebar_threads ADD COLUMN main_worktree_paths TEXT),
        sql!(ALTER TABLE sidebar_threads ADD COLUMN main_worktree_paths_order TEXT),
        sql!(
            CREATE TABLE IF NOT EXISTS archived_git_worktrees(
                id INTEGER PRIMARY KEY,
                worktree_path TEXT NOT NULL,
                main_repo_path TEXT NOT NULL,
                branch_name TEXT,
                staged_commit_hash TEXT,
                unstaged_commit_hash TEXT,
                original_commit_hash TEXT
            ) STRICT;

            CREATE TABLE IF NOT EXISTS thread_archived_worktrees(
                session_id TEXT NOT NULL,
                archived_worktree_id INTEGER NOT NULL REFERENCES archived_git_worktrees(id),
                PRIMARY KEY (session_id, archived_worktree_id)
            ) STRICT;
        ),
        sql!(ALTER TABLE sidebar_threads ADD COLUMN remote_connection TEXT),
        sql!(ALTER TABLE sidebar_threads ADD COLUMN thread_id BLOB),
        sql!(
            UPDATE sidebar_threads SET thread_id = randomblob(16) WHERE thread_id IS NULL;

            CREATE TABLE thread_archived_worktrees_v2(
                thread_id BLOB NOT NULL,
                archived_worktree_id INTEGER NOT NULL REFERENCES archived_git_worktrees(id),
                PRIMARY KEY (thread_id, archived_worktree_id)
            ) STRICT;

            INSERT INTO thread_archived_worktrees_v2(thread_id, archived_worktree_id)
            SELECT s.thread_id, t.archived_worktree_id
            FROM thread_archived_worktrees t
            JOIN sidebar_threads s ON s.session_id = t.session_id;

            DROP TABLE thread_archived_worktrees;
            ALTER TABLE thread_archived_worktrees_v2 RENAME TO thread_archived_worktrees;

            CREATE TABLE sidebar_threads_v2(
                thread_id BLOB PRIMARY KEY,
                session_id TEXT,
                agent_id TEXT,
                title TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                created_at TEXT,
                folder_paths TEXT,
                folder_paths_order TEXT,
                archived INTEGER DEFAULT 0,
                main_worktree_paths TEXT,
                main_worktree_paths_order TEXT,
                remote_connection TEXT
            ) STRICT;

            INSERT INTO sidebar_threads_v2(thread_id, session_id, agent_id, title, updated_at, created_at, folder_paths, folder_paths_order, archived, main_worktree_paths, main_worktree_paths_order, remote_connection)
            SELECT thread_id, session_id, agent_id, title, updated_at, created_at, folder_paths, folder_paths_order, archived, main_worktree_paths, main_worktree_paths_order, remote_connection
            FROM sidebar_threads;

            DROP TABLE sidebar_threads;
            ALTER TABLE sidebar_threads_v2 RENAME TO sidebar_threads;
        ),
        sql!(
            DELETE FROM thread_archived_worktrees
            WHERE thread_id IN (
                SELECT thread_id FROM sidebar_threads WHERE session_id IS NULL
            );

            DELETE FROM sidebar_threads WHERE session_id IS NULL;

            DELETE FROM archived_git_worktrees
            WHERE id NOT IN (
                SELECT archived_worktree_id FROM thread_archived_worktrees
            );
        ),
        sql!(
            ALTER TABLE sidebar_threads ADD COLUMN interacted_at TEXT;
        ),
        sql!(
            ALTER TABLE sidebar_threads ADD COLUMN title_override TEXT;
        ),
        r#"
            ALTER TABLE sidebar_threads ADD COLUMN session_remote_key TEXT NOT NULL DEFAULT '';
            CREATE TABLE IF NOT EXISTS sidebar_thread_aliases(
                old_thread_id BLOB PRIMARY KEY,
                canonical_thread_id BLOB NOT NULL
            ) STRICT;
        "#,
        sql!(
            CREATE TABLE IF NOT EXISTS sidebar_thread_merge_backups(
                thread_id BLOB NOT NULL,
                metadata TEXT NOT NULL,
                PRIMARY KEY (thread_id, metadata)
            ) STRICT;
        ),
        sql!(
            CREATE TABLE IF NOT EXISTS sidebar_thread_tombstones(
                thread_id BLOB PRIMARY KEY
            ) STRICT;
        ),
        sql!(
            ALTER TABLE sidebar_threads ADD COLUMN delta_clones TEXT;
        ),
    ];
}

db::static_connection!(ThreadMetadataDb, []);

impl ThreadMetadataDb {
    pub(crate) fn alias_on_connection(
        conn: &db::sqlez::connection::Connection,
        thread_id: ThreadId,
    ) -> anyhow::Result<Option<ThreadId>> {
        conn.select_row_bound::<ThreadId, ThreadId>(
            "SELECT canonical_thread_id FROM sidebar_thread_aliases WHERE old_thread_id = ?1",
        )?(thread_id)
    }

    fn list_aliases(&self) -> anyhow::Result<Vec<(ThreadId, ThreadId)>> {
        self.select::<(ThreadId, ThreadId)>(
            "SELECT old_thread_id, canonical_thread_id FROM sidebar_thread_aliases",
        )?()
    }
    async fn ensure_session_identity(&self) -> anyhow::Result<()> {
        self.write(|conn| {
            conn.with_savepoint("session_identity_migration", || {
                conn.exec("UPDATE sidebar_threads SET thread_id = thread_id WHERE 0")?()?;
                let indexed = conn.select_row::<i64>(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' \
                     AND name = 'sidebar_threads_session_identity'",
                )?()?.unwrap_or(0) != 0;
                if indexed {
                    return Ok(());
                }
                let rows = conn.select::<ThreadMetadata>(Self::LIST_QUERY)?()?;
                let mut sessions = HashSet::default();
                for row in rows {
                    let remote = row.remote_connection.as_ref()
                        .map(|remote| remote::remote_connection_persistence_key(remote))
                        .unwrap_or_default();
                    conn.exec_bound::<(String, ThreadId)>(
                        "UPDATE sidebar_threads SET session_remote_key = ?1 WHERE thread_id = ?2",
                    )?((remote.clone(), row.thread_id))?;
                    if let Some(session) = row.session_id.as_ref()
                        && !sessions.insert((row.agent_id.clone(), remote, session.clone()))
                    {
                        Self::save_on_connection(conn, row, false)?;
                    }
                }
                conn.exec("CREATE UNIQUE INDEX sidebar_threads_session_identity \
                    ON sidebar_threads(COALESCE(agent_id, 'Zed Agent'), session_remote_key, session_id) \
                    WHERE session_id IS NOT NULL")?()?;
                Ok(())
            })
        }).await
    }
    #[allow(dead_code)]
    pub fn list_ids(&self) -> anyhow::Result<Vec<ThreadId>> {
        self.select::<ThreadId>(
            "SELECT thread_id FROM sidebar_threads \
             ORDER BY updated_at DESC",
        )?()
    }

    const LIST_QUERY: &str = "SELECT thread_id, session_id, agent_id, title, updated_at, \
        created_at, interacted_at, folder_paths, folder_paths_order, archived, main_worktree_paths, \
        main_worktree_paths_order, remote_connection, title_override, delta_clones \
        FROM sidebar_threads \
        ORDER BY updated_at DESC";

    const LIST_QUERY_WITHOUT_DELTA_CLONES: &str = "SELECT thread_id, session_id, agent_id, \
        title, updated_at, created_at, interacted_at, folder_paths, folder_paths_order, archived, \
        main_worktree_paths, main_worktree_paths_order, remote_connection, title_override, NULL \
        FROM sidebar_threads \
        ORDER BY updated_at DESC";

    /// List all sidebar thread metadata, ordered by updated_at descending.
    ///
    /// Only returns threads that have a `session_id`.
    pub fn list(&self) -> anyhow::Result<Vec<ThreadMetadata>> {
        self.select::<ThreadMetadata>(Self::LIST_QUERY)?()
    }

    /// Upsert metadata for a thread.
    ///
    /// Drafts are persisted with `session_id = None`. They get a real
    /// session_id on promotion (when the first message is sent) and
    /// then flow through this same upsert path.
    pub async fn save(&self, row: ThreadMetadata) -> anyhow::Result<Option<ThreadMetadata>> {
        self.ensure_session_identity().await?;
        self.write(move |conn| Self::save_on_connection(conn, row, false))
            .await
    }

    async fn save_import(&self, row: ThreadMetadata) -> anyhow::Result<Option<ThreadMetadata>> {
        self.ensure_session_identity().await?;
        self.write(move |conn| Self::save_on_connection(conn, row, true))
            .await
    }

    fn save_on_connection(
        conn: &db::sqlez::connection::Connection,
        row: ThreadMetadata,
        imported: bool,
    ) -> anyhow::Result<Option<ThreadMetadata>> {
        conn.with_savepoint("save_thread_metadata", || {
            Self::save_on_connection_locked(conn, row, imported)
        })
    }

    fn save_on_connection_locked(
        conn: &db::sqlez::connection::Connection,
        row: ThreadMetadata,
        imported: bool,
    ) -> anyhow::Result<Option<ThreadMetadata>> {
        conn.exec("UPDATE sidebar_threads SET thread_id = thread_id WHERE 0")?()?;
        let mut row = row;
        let deleted = conn.select_row_bound::<ThreadId, i64>(
            "SELECT COUNT(*) FROM sidebar_thread_tombstones WHERE thread_id = ?1",
        )?(row.thread_id)?
        .unwrap_or(0)
            != 0;
        if deleted {
            return Ok(None);
        }
        if row.session_id.is_none() {
            if let Some(existing) = conn.select::<ThreadMetadata>(Self::LIST_QUERY)?()?
                .into_iter()
                .find(|existing| existing.thread_id == row.thread_id)
            {
                if existing.session_id.is_some() {
                    let mut existing = existing;
                    let archived = existing.archived;
                    existing.merge_session_state(&row);
                    existing.archived = archived;
                    row = existing;
                }
            }
        }
        let alias = Self::alias_on_connection(conn, row.thread_id)?;
        if let Some(canonical) = alias {
            let exists = conn.select_row_bound::<ThreadId, i64>(
                "SELECT COUNT(*) FROM sidebar_threads WHERE thread_id = ?1",
            )?(canonical)?
            .unwrap_or(0)
                != 0;
            if !exists {
                return Ok(None);
            }
        }
        if row.session_id.is_some() || alias.is_some() {
            let rows = conn.select::<ThreadMetadata>(Self::LIST_QUERY)?()?;
            let persisted = rows
                .iter()
                .find(|existing| existing.thread_id == row.thread_id);
            let owner = rows.iter().find(|existing| {
                (imported || existing.thread_id != row.thread_id)
                    && (if let Some(canonical) = alias {
                        existing.thread_id == canonical
                    } else {
                        row.session_id.is_some()
                            && existing.session_id == row.session_id
                            && existing.agent_id == row.agent_id
                            && existing
                                .remote_connection
                                .as_ref()
                                .map(|remote| remote::remote_connection_persistence_key(remote))
                                == row
                                    .remote_connection
                                    .as_ref()
                                    .map(|remote| remote::remote_connection_persistence_key(remote))
                    })
            });
            if let Some(mut owner) = owner.cloned() {
                if imported {
                    if owner.thread_id != row.thread_id {
                        if let Some(persisted) = persisted {
                            owner.merge_session_state(persisted);
                        }
                        for (main, folder) in row.worktree_paths.ordered_pairs() {
                            owner.worktree_paths.add_path(main, folder);
                        }
                    }
                    owner.title = row.title.clone();
                    owner.updated_at = row.updated_at;
                } else {
                    if let Some(persisted) = persisted {
                        owner.merge_session_state(persisted);
                    }
                    owner.merge_session_state(&row);
                }
                if owner.thread_id != row.thread_id {
                    // Conflicting user fields cannot all fit in the canonical row.
                    conn.exec_bound::<ThreadId>(
                        "INSERT OR IGNORE INTO sidebar_thread_merge_backups(thread_id, metadata) \
                         SELECT thread_id, json_object('session_id', session_id, 'agent_id', agent_id, \
                         'title', title, 'title_override', title_override, 'updated_at', updated_at, \
                         'created_at', created_at, 'interacted_at', interacted_at, 'archived', archived, \
                         'folder_paths', folder_paths, 'folder_paths_order', folder_paths_order, \
                         'main_worktree_paths', main_worktree_paths, \
                         'main_worktree_paths_order', main_worktree_paths_order, \
                         'session_remote_key', session_remote_key) \
                         FROM sidebar_threads WHERE thread_id = ?1",
                    )?(row.thread_id)?;
                    let folder_paths = row.folder_paths().serialize();
                    let main_paths = row.main_worktree_paths().serialize();
                    let backup = serde_json::json!({
                        "session_id": row.session_id.as_ref().map(|id| id.0.as_ref()),
                        "agent_id": row.agent_id.as_ref(),
                        "title": row.title.as_deref(),
                        "title_override": row.title_override.as_deref(),
                        "updated_at": row.updated_at.to_rfc3339(),
                        "created_at": row.created_at.map(|time| time.to_rfc3339()),
                        "interacted_at": row.interacted_at.map(|time| time.to_rfc3339()),
                        "archived": row.archived,
                        "folder_paths": folder_paths.paths,
                        "folder_paths_order": folder_paths.order,
                        "main_worktree_paths": main_paths.paths,
                        "main_worktree_paths_order": main_paths.order,
                        "session_remote_key": row.remote_connection.as_ref().map(|remote|
                            remote::remote_connection_persistence_key(remote)),
                    })
                    .to_string();
                    conn.exec_bound::<(ThreadId, String)>(
                        "INSERT OR IGNORE INTO sidebar_thread_merge_backups(thread_id, metadata) \
                         VALUES (?1, ?2)",
                    )?((row.thread_id, backup))?;
                    conn.exec_bound::<(ThreadId, ThreadId)>(
                        "INSERT OR IGNORE INTO thread_archived_worktrees \
                         (thread_id, archived_worktree_id) SELECT ?1, archived_worktree_id \
                         FROM thread_archived_worktrees WHERE thread_id = ?2",
                    )?((owner.thread_id, row.thread_id))?;
                    conn.exec_bound::<(ThreadId, ThreadId)>(
                        "UPDATE sidebar_thread_aliases SET canonical_thread_id = ?1 \
                         WHERE canonical_thread_id = ?2",
                    )?((owner.thread_id, row.thread_id))?;
                    conn.exec_bound::<(ThreadId, ThreadId)>(
                        "INSERT OR REPLACE INTO sidebar_thread_aliases \
                         (old_thread_id, canonical_thread_id) VALUES (?1, ?2)",
                    )?((row.thread_id, owner.thread_id))?;
                    let has_kvp = conn.select_row::<i64>(
                        "SELECT COUNT(*) FROM sqlite_schema \
                         WHERE type = 'table' AND name = 'scoped_kv_store'",
                    )?()?
                    .unwrap_or(0)
                        != 0;
                    if has_kvp {
                        conn.exec_bound::<(String, String)>(
                            "INSERT OR IGNORE INTO scoped_kv_store(namespace, key, value) \
                         SELECT namespace, ?1, value FROM scoped_kv_store \
                         WHERE namespace = 'agent_draft_prompts' AND key = ?2",
                        )?((
                            owner.thread_id.to_key_string(),
                            row.thread_id.to_key_string(),
                        ))?;
                    }
                    conn.exec_bound::<ThreadId>(
                        "DELETE FROM thread_archived_worktrees WHERE thread_id = ?1",
                    )?(row.thread_id)?;
                    conn.exec_bound::<ThreadId>(
                        "DELETE FROM sidebar_threads WHERE thread_id = ?1",
                    )?(row.thread_id)?;
                }
                row = owner;
            }
        }
        let session_id = row.session_id.as_ref().map(|s| s.0.clone());
        let agent_id = if row.agent_id.as_ref() == ZED_AGENT_ID.as_ref() {
            None
        } else {
            Some(row.agent_id.to_string())
        };
        let title = row
            .title
            .as_ref()
            .map(|t| t.to_string())
            .unwrap_or_default();
        let updated_at = row.updated_at.to_rfc3339();
        let created_at = row.created_at.map(|dt| dt.to_rfc3339());
        let interacted_at = row.interacted_at.map(|dt| dt.to_rfc3339());
        let serialized = row.folder_paths().serialize();
        let (folder_paths, folder_paths_order) = if row.folder_paths().is_empty() {
            (None, None)
        } else {
            (Some(serialized.paths), Some(serialized.order))
        };
        let main_serialized = row.main_worktree_paths().serialize();
        let (main_worktree_paths, main_worktree_paths_order) =
            if row.main_worktree_paths().is_empty() {
                (None, None)
            } else {
                (Some(main_serialized.paths), Some(main_serialized.order))
            };
        let remote_connection = row
            .remote_connection
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("serialize thread metadata remote connection")?;
        let session_remote_key = row
            .remote_connection
            .as_ref()
            .map(|remote| remote::remote_connection_persistence_key(remote))
            .unwrap_or_default();
        let title_override = row.title_override.as_ref().map(|t| t.to_string());
        let delta_clones = row.worktree_paths.serialized_delta_clones();
        let thread_id = row.thread_id;
        let archived = row.archived;

        let sql = "INSERT INTO sidebar_threads(thread_id, session_id, agent_id, title, updated_at, created_at, interacted_at, folder_paths, folder_paths_order, archived, main_worktree_paths, main_worktree_paths_order, remote_connection, title_override, session_remote_key, delta_clones) \
                       VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16) \
                       ON CONFLICT(thread_id) DO UPDATE SET \
                           session_id = COALESCE(excluded.session_id, sidebar_threads.session_id), \
                           agent_id = excluded.agent_id, \
                           title = excluded.title, \
                           updated_at = excluded.updated_at, \
                           created_at = excluded.created_at, \
                           interacted_at = excluded.interacted_at, \
                           folder_paths = excluded.folder_paths, \
                           folder_paths_order = excluded.folder_paths_order, \
                           archived = excluded.archived, \
                           main_worktree_paths = excluded.main_worktree_paths, \
                           main_worktree_paths_order = excluded.main_worktree_paths_order, \
                           remote_connection = excluded.remote_connection, \
                           title_override = excluded.title_override, \
                           session_remote_key = excluded.session_remote_key, \
                           delta_clones = excluded.delta_clones";
        let mut stmt = Statement::prepare(conn, sql)?;
        let mut i = stmt.bind(&thread_id, 1)?;
        i = stmt.bind(&session_id, i)?;
        i = stmt.bind(&agent_id, i)?;
        i = stmt.bind(&title, i)?;
        i = stmt.bind(&updated_at, i)?;
        i = stmt.bind(&created_at, i)?;
        i = stmt.bind(&interacted_at, i)?;
        i = stmt.bind(&folder_paths, i)?;
        i = stmt.bind(&folder_paths_order, i)?;
        i = stmt.bind(&archived, i)?;
        i = stmt.bind(&main_worktree_paths, i)?;
        i = stmt.bind(&main_worktree_paths_order, i)?;
        i = stmt.bind(&remote_connection, i)?;
        i = stmt.bind(&title_override, i)?;
        i = stmt.bind(&session_remote_key, i)?;
        stmt.bind(&delta_clones, i)?;
        stmt.exec()?;
        Ok(Some(row))
    }

    /// Delete metadata for a single thread.
    pub async fn delete(&self, thread_id: ThreadId) -> anyhow::Result<()> {
        self.write(move |conn| {
            conn.with_savepoint("delete_thread_metadata", || {
                conn.exec_bound::<(ThreadId, ThreadId)>(
                    "INSERT OR IGNORE INTO sidebar_thread_tombstones(thread_id) \
                     SELECT ?1 WHERE EXISTS (SELECT 1 FROM sidebar_thread_aliases WHERE canonical_thread_id = ?2)",
                )?((thread_id, thread_id))?;
                let mut stmt =
                    Statement::prepare(conn, "DELETE FROM sidebar_threads WHERE thread_id = ?")?;
                stmt.bind(&thread_id, 1)?;
                stmt.exec()
            })
        })
        .await
    }

    pub async fn prune_empty_draft(
        &self,
        thread_id: ThreadId,
        protect_panels: bool,
    ) -> anyhow::Result<bool> {
        self.write(move |conn| {
            conn.with_savepoint("prune_empty_draft", || {
                let canonical_id = Self::alias_on_connection(conn, thread_id)?.unwrap_or(thread_id);
                if protect_panels || canonical_id != thread_id {
                let mut panels = conn.select::<String>(
                    "SELECT value FROM scoped_kv_store WHERE namespace = 'agent_panel'",
                )?()?;
                if let Some(legacy) = conn.select_row::<String>(
                    "SELECT value FROM kv_store WHERE key = 'agent_panel'",
                )?()? {
                    panels.push(legacy);
                }
                let protected = crate::agent_panel::serialized_panel_draft_ids(panels)?;
                if protected.contains(&thread_id) || protected.contains(&canonical_id) {
                    return Ok(false);
                }
                }
                // Another process may hold an empty draft that has not been serialized.
                // If pruned, it will recreate metadata when it saves real content.
                let mut stmt = Statement::prepare(conn,
                    "DELETE FROM sidebar_threads WHERE thread_id = ?1 AND session_id IS NULL \
                     AND NOT EXISTS (SELECT 1 FROM scoped_kv_store WHERE namespace = 'agent_draft_prompts' AND key IN (?2, ?3)) \
                     RETURNING thread_id")?;
                stmt.bind(&canonical_id, 1)?;
                stmt.bind(&thread_id.to_key_string(), 2)?;
                stmt.bind(&canonical_id.to_key_string(), 3)?;
                let deleted = stmt.maybe_row::<ThreadId>()?.is_some();
                if deleted {
                    conn.exec_bound::<(ThreadId, ThreadId)>(
                        "INSERT OR IGNORE INTO sidebar_thread_tombstones(thread_id) \
                         SELECT ?1 WHERE EXISTS (SELECT 1 FROM sidebar_thread_aliases WHERE canonical_thread_id = ?2)",
                    )?((canonical_id, canonical_id))?;
                }
                Ok(deleted)
            })
        }).await
    }

    pub async fn create_archived_worktree(
        &self,
        worktree_path: String,
        main_repo_path: String,
        branch_name: Option<String>,
        staged_commit_hash: String,
        unstaged_commit_hash: String,
        original_commit_hash: String,
    ) -> anyhow::Result<i64> {
        self.write(move |conn| {
            let mut stmt = Statement::prepare(
                conn,
                "INSERT INTO archived_git_worktrees(worktree_path, main_repo_path, branch_name, staged_commit_hash, unstaged_commit_hash, original_commit_hash) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
                 RETURNING id",
            )?;
            let mut i = stmt.bind(&worktree_path, 1)?;
            i = stmt.bind(&main_repo_path, i)?;
            i = stmt.bind(&branch_name, i)?;
            i = stmt.bind(&staged_commit_hash, i)?;
            i = stmt.bind(&unstaged_commit_hash, i)?;
            stmt.bind(&original_commit_hash, i)?;
            stmt.maybe_row::<i64>()?.context("expected RETURNING id")
        })
        .await
    }

    pub async fn link_thread_to_archived_worktree(
        &self,
        thread_id: ThreadId,
        archived_worktree_id: i64,
    ) -> anyhow::Result<()> {
        self.write(move |conn| {
            let mut stmt = Statement::prepare(
                conn,
                "INSERT INTO thread_archived_worktrees(thread_id, archived_worktree_id) \
                 VALUES (?1, ?2)",
            )?;
            let i = stmt.bind(&thread_id, 1)?;
            stmt.bind(&archived_worktree_id, i)?;
            stmt.exec()
        })
        .await
    }

    pub async fn get_archived_worktrees_for_thread(
        &self,
        thread_id: ThreadId,
    ) -> anyhow::Result<Vec<ArchivedGitWorktree>> {
        self.select_bound::<ThreadId, ArchivedGitWorktree>(
            "SELECT a.id, a.worktree_path, a.main_repo_path, a.branch_name, a.staged_commit_hash, a.unstaged_commit_hash, a.original_commit_hash \
             FROM archived_git_worktrees a \
             JOIN thread_archived_worktrees t ON a.id = t.archived_worktree_id \
             WHERE t.thread_id = ?1",
        )?(thread_id)
    }

    pub async fn delete_archived_worktree(&self, id: i64) -> anyhow::Result<()> {
        self.write(move |conn| {
            let mut stmt = Statement::prepare(
                conn,
                "DELETE FROM thread_archived_worktrees WHERE archived_worktree_id = ?",
            )?;
            stmt.bind(&id, 1)?;
            stmt.exec()?;

            let mut stmt =
                Statement::prepare(conn, "DELETE FROM archived_git_worktrees WHERE id = ?")?;
            stmt.bind(&id, 1)?;
            stmt.exec()
        })
        .await
    }

    pub async fn unlink_thread_from_all_archived_worktrees(
        &self,
        thread_id: ThreadId,
    ) -> anyhow::Result<()> {
        self.write(move |conn| {
            let mut stmt = Statement::prepare(
                conn,
                "DELETE FROM thread_archived_worktrees WHERE thread_id = ?",
            )?;
            stmt.bind(&thread_id, 1)?;
            stmt.exec()
        })
        .await
    }

    pub async fn is_archived_worktree_referenced(
        &self,
        archived_worktree_id: i64,
    ) -> anyhow::Result<bool> {
        self.select_row_bound::<i64, i64>(
            "SELECT COUNT(*) FROM thread_archived_worktrees WHERE archived_worktree_id = ?1",
        )?(archived_worktree_id)
        .map(|count| count.unwrap_or(0) > 0)
    }

    pub fn get_all_archived_branch_names(
        &self,
    ) -> anyhow::Result<HashMap<ThreadId, HashMap<PathBuf, String>>> {
        let rows = self.select::<(ThreadId, String, String)>(
            "SELECT t.thread_id, a.worktree_path, a.branch_name \
             FROM thread_archived_worktrees t \
             JOIN archived_git_worktrees a ON a.id = t.archived_worktree_id \
             WHERE a.branch_name IS NOT NULL \
             ORDER BY a.id ASC",
        )?()?;

        let mut result: HashMap<ThreadId, HashMap<PathBuf, String>> = HashMap::default();
        for (thread_id, worktree_path, branch_name) in rows {
            result
                .entry(thread_id)
                .or_default()
                .insert(PathBuf::from(worktree_path), branch_name);
        }
        Ok(result)
    }
}

impl Column for ThreadMetadata {
    fn column(statement: &mut Statement, start_index: i32) -> anyhow::Result<(Self, i32)> {
        let (thread_id_uuid, next): (uuid::Uuid, i32) = Column::column(statement, start_index)?;
        let (id, next): (Option<Arc<str>>, i32) = Column::column(statement, next)?;
        let (agent_id, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (title, next): (String, i32) = Column::column(statement, next)?;
        let (updated_at_str, next): (String, i32) = Column::column(statement, next)?;
        let (created_at_str, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (interacted_at_str, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (folder_paths_str, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (folder_paths_order_str, next): (Option<String>, i32) =
            Column::column(statement, next)?;
        let (archived, next): (bool, i32) = Column::column(statement, next)?;
        let (main_worktree_paths_str, next): (Option<String>, i32) =
            Column::column(statement, next)?;
        let (main_worktree_paths_order_str, next): (Option<String>, i32) =
            Column::column(statement, next)?;
        let (remote_connection_json, next): (Option<String>, i32) =
            Column::column(statement, next)?;
        let (title_override, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (delta_clones, next): (Option<String>, i32) = Column::column(statement, next)?;

        let agent_id = agent_id
            .map(|id| AgentId::new(id))
            .unwrap_or(ZED_AGENT_ID.clone());

        let updated_at = DateTime::parse_from_rfc3339(&updated_at_str)?.with_timezone(&Utc);
        let created_at = created_at_str
            .as_deref()
            .map(DateTime::parse_from_rfc3339)
            .transpose()?
            .map(|dt| dt.with_timezone(&Utc));

        let interacted_at = interacted_at_str
            .as_deref()
            .map(DateTime::parse_from_rfc3339)
            .transpose()?
            .map(|dt| dt.with_timezone(&Utc));

        let remote_connection = remote_connection_json
            .as_deref()
            .map(serde_json::from_str::<RemoteConnectionOptions>)
            .transpose()
            .context("deserialize thread metadata remote connection")?;

        let worktree_paths = worktree_paths_from_columns((
            folder_paths_str,
            folder_paths_order_str,
            main_worktree_paths_str,
            main_worktree_paths_order_str,
            delta_clones,
        ));

        let thread_id = ThreadId(thread_id_uuid);

        Ok((
            ThreadMetadata {
                thread_id,
                session_id: id.map(acp::SessionId::new),
                agent_id,
                title: if title.is_empty() || title == DEFAULT_THREAD_TITLE {
                    None
                } else {
                    Some(title.into())
                },
                title_override: title_override
                    .filter(|t| !t.is_empty())
                    .map(SharedString::from),
                updated_at,
                created_at,
                interacted_at,
                worktree_paths,
                remote_connection,
                archived,
            },
            next,
        ))
    }
}

impl Column for ArchivedGitWorktree {
    fn column(statement: &mut Statement, start_index: i32) -> anyhow::Result<(Self, i32)> {
        let (id, next): (i64, i32) = Column::column(statement, start_index)?;
        let (worktree_path_str, next): (String, i32) = Column::column(statement, next)?;
        let (main_repo_path_str, next): (String, i32) = Column::column(statement, next)?;
        let (branch_name, next): (Option<String>, i32) = Column::column(statement, next)?;
        let (staged_commit_hash, next): (String, i32) = Column::column(statement, next)?;
        let (unstaged_commit_hash, next): (String, i32) = Column::column(statement, next)?;
        let (original_commit_hash, next): (String, i32) = Column::column(statement, next)?;

        Ok((
            ArchivedGitWorktree {
                id,
                worktree_path: PathBuf::from(worktree_path_str),
                main_repo_path: PathBuf::from(main_repo_path_str),
                branch_name,
                staged_commit_hash,
                unstaged_commit_hash,
                original_commit_hash,
            },
            next,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp_thread::StubAgentConnection;
    use action_log::ActionLog;
    use agent::DbThread;
    use agent_client_protocol::{v1::schema as acp_v1, v2::schema as acp};
    use gpui::{TestAppContext, VisualTestContext};
    use project::FakeFs;
    use project::Project;
    use remote::WslConnectionOptions;
    use std::path::Path;
    use std::rc::Rc;
    use workspace::MultiWorkspace;

    fn make_db_thread(title: &str, updated_at: DateTime<Utc>) -> DbThread {
        DbThread {
            title: title.to_string().into(),
            messages: Vec::new(),
            updated_at,
            detailed_summary: None,
            initial_project_snapshot: None,
            cumulative_token_usage: Default::default(),
            request_token_usage: Default::default(),
            model: None,
            profile: None,
            subagent_context: None,
            speed: None,
            thinking_enabled: false,
            thinking_effort: None,
            thread_only: false,
            profile_downgraded_for_restricted_workspace: false,
            draft_prompt: None,
            ui_scroll_position: None,
            sandboxed_terminal_temp_dir: None,
            sandbox_grants: Default::default(),
        }
    }

    fn make_metadata(
        session_id: &str,
        title: &str,
        updated_at: DateTime<Utc>,
        folder_paths: PathList,
    ) -> ThreadMetadata {
        ThreadMetadata {
            thread_id: ThreadId::new(),
            archived: false,
            session_id: Some(acp::SessionId::new(session_id)),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: if title.is_empty() {
                None
            } else {
                Some(title.to_string().into())
            },
            title_override: None,
            updated_at,
            created_at: Some(updated_at),
            interacted_at: None,
            worktree_paths: WorktreePaths::from_folder_paths(&folder_paths),
            remote_connection: None,
        }
    }

    fn init_test(cx: &mut TestAppContext) {
        let fs = FakeFs::new(cx.executor());
        cx.update(|cx| {
            let settings_store = settings::SettingsStore::test(cx);
            cx.set_global(settings_store);
            cx.set_global(db::AppDatabase::test_new());
            theme_settings::init(theme::LoadThemes::JustBase, cx);
            editor::init(cx);
            release_channel::init("0.0.0".parse().unwrap(), cx);
            <dyn Fs>::set_global(fs, cx);
            ThreadMetadataStore::init_global(cx);
            ThreadStore::init_global(cx);
            language_model::LanguageModelRegistry::test(cx);
        });
        cx.run_until_parked();
    }

    #[gpui::test]
    async fn test_startup_cleanup_preserves_saved_and_current_drafts(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(cx, |store, _| store.db.clone());
        let mut ghost = make_metadata("ghost", "Real title", Utc::now(), PathList::default());
        ghost.session_id = None;
        let mut saved = ghost.clone();
        saved.thread_id = ThreadId::new();
        let mut current = ghost.clone();
        current.thread_id = ThreadId::new();
        let session = make_metadata("real", "Real title", Utc::now(), PathList::default());
        for row in [&ghost, &saved, &current, &session] {
            db.save(row.clone()).await.unwrap();
        }
        let prompt = vec![acp::ContentBlock::Text(acp::TextContent::new("draft"))];
        cx.update(|cx| crate::draft_prompt_store::write(saved.thread_id, &prompt, cx))
            .await
            .unwrap();
        let kvp = cx.update(|cx| KeyValueStore::global(cx));
        kvp.scoped("agent_panel")
            .write(
                "cleanup-test".into(),
                serde_json::json!({"selected_agent": null, "new_draft_thread_id": current.thread_id}).to_string(),
            )
            .await
            .unwrap();

        store.update(cx, |store, cx| store.reload(cx)).await;
        cx.run_until_parked();
        store.read_with(cx, |store, _| {
            assert!(store.entry(ghost.thread_id).is_none());
            assert!(store.entry(saved.thread_id).is_some());
            assert!(store.entry(current.thread_id).is_some());
            assert!(store.entry(session.thread_id).is_some());
        });
        assert!(
            db.list()
                .unwrap()
                .iter()
                .all(|row| row.thread_id != ghost.thread_id)
        );
    }

    #[gpui::test]
    async fn test_prune_alias_checks_canonical_protection(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(cx, |store, _| store.db.clone());
        let mut candidate = make_metadata("draft", "Draft", Utc::now(), PathList::default());
        candidate.session_id = None;
        let canonical = candidate.thread_id;
        let old = ThreadId::new();
        db.save(candidate).await.unwrap();
        db.write(move |conn| {
            conn.exec_bound::<(ThreadId, ThreadId)>(
                "INSERT INTO sidebar_thread_aliases(old_thread_id, canonical_thread_id) VALUES (?1, ?2)",
            )?((old, canonical))
        }).await.unwrap();
        let panel = serde_json::json!({"selected_agent": null, "new_draft_thread_id": canonical})
            .to_string();
        db.write(move |conn| conn.exec_bound::<&str>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_panel', 'alias-test', ?1)")?(&panel)).await.unwrap();
        assert!(!db.prune_empty_draft(old, true).await.unwrap());
        assert!(!db.prune_empty_draft(old, false).await.unwrap());
        db.write(|conn| {
            conn.exec("DELETE FROM scoped_kv_store WHERE namespace = 'agent_panel'")?()
        })
        .await
        .unwrap();
        let key = canonical.to_key_string();
        db.write(move |conn| conn.exec_bound::<&str>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_draft_prompts', ?1, 'prompt')")?(&key)).await.unwrap();
        assert!(!db.prune_empty_draft(old, false).await.unwrap());
        db.write(|conn| {
            conn.exec("DELETE FROM scoped_kv_store WHERE namespace = 'agent_draft_prompts'")?()
        })
        .await
        .unwrap();
        assert!(db.prune_empty_draft(old, true).await.unwrap());
        assert!(db.list().unwrap().is_empty());
    }

    #[gpui::test]
    async fn test_prune_rechecks_database_and_preserves_queue_order(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(cx, |store, _| store.db.clone());
        let mut candidate = make_metadata("real", "Title", Utc::now(), PathList::default());
        candidate.session_id = None;
        db.save(candidate.clone()).await.unwrap();
        let mut uncached = candidate.clone();
        uncached.thread_id = ThreadId::new();
        db.save(uncached.clone()).await.unwrap();
        store.update(cx, |store, _| {
            store.prune_empty_draft(uncached.thread_id, None)
        });
        cx.run_until_parked();
        assert!(
            db.list()
                .unwrap()
                .iter()
                .all(|row| row.thread_id != uncached.thread_id)
        );

        let key = candidate.thread_id.to_key_string();
        db.write({
            let key = key.clone();
            move |conn| conn.exec_bound::<(&str, &str)>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_draft_prompts', ?1, ?2)")?((&key, "invalid json"))
        }).await.unwrap();
        assert!(
            !db.prune_empty_draft(candidate.thread_id, true)
                .await
                .unwrap()
        );
        assert!(
            !db.prune_empty_draft(candidate.thread_id, false)
                .await
                .unwrap()
        );
        store.update(cx, |store, _| {
            store.cache_thread_metadata(candidate.clone());
            store.prune_empty_draft(candidate.thread_id, None);
        });
        cx.run_until_parked();
        assert_eq!(
            store.read_with(cx, |store, _| store.entry(candidate.thread_id).cloned()),
            Some(candidate.clone())
        );
        db.write({
            let key = key.clone();
            move |conn| conn.exec_bound::<&str>("DELETE FROM scoped_kv_store WHERE namespace = 'agent_draft_prompts' AND key = ?1")?(&key)
        }).await.unwrap();

        let panel =
            serde_json::json!({"selected_agent": null, "new_draft_thread_id": candidate.thread_id})
                .to_string();
        db.write(move |conn| conn.exec_bound::<&str>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_panel', 'test', ?1)")?(&panel)).await.unwrap();
        assert!(
            !db.prune_empty_draft(candidate.thread_id, true)
                .await
                .unwrap()
        );
        db.write(|conn| {
            conn.exec("DELETE FROM scoped_kv_store WHERE namespace = 'agent_panel'")?()
        })
        .await
        .unwrap();
        db.write(|conn| {
            conn.exec("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_panel', 'broken', '{')")?()
        }).await.unwrap();
        assert!(
            db.prune_empty_draft(candidate.thread_id, true)
                .await
                .is_err()
        );
        db.write(|conn| {
            conn.exec("DELETE FROM scoped_kv_store WHERE namespace = 'agent_panel'")?()
        })
        .await
        .unwrap();

        let mut promoted = candidate.clone();
        promoted.session_id = Some(acp::SessionId::new("real"));
        store.update(cx, |store, _| {
            store
                .pending_thread_ops_tx
                .try_send(DbOperation::Upsert(promoted.clone()))
                .unwrap();
            store
                .pending_thread_ops_tx
                .try_send(DbOperation::PruneEmptyDraft(
                    candidate.thread_id,
                    Some(candidate.clone()),
                    true,
                    None,
                ))
                .unwrap();
        });
        cx.run_until_parked();
        assert_eq!(db.list().unwrap()[0].session_id, promoted.session_id);
        store.update(cx, |store, _| {
            store.prune_empty_draft(candidate.thread_id, None)
        });
        cx.run_until_parked();
        assert_eq!(db.list().unwrap()[0].session_id, promoted.session_id);
        assert_eq!(
            store.read_with(cx, |store, _| store.entry(candidate.thread_id).cloned()),
            Some(promoted.clone())
        );

        store.update(cx, |store, cx| {
            store.save(promoted.clone(), cx);
            store.finish_prune(&candidate, true, None, cx);
            assert_eq!(store.entry(candidate.thread_id), Some(&promoted));
        });
    }

    #[gpui::test]
    async fn test_prune_empty_drafts_rechecks_stale_bulk_candidates(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(cx, |store, _| store.db.clone());
        let mut empty = make_metadata("empty", "", Utc::now(), PathList::default());
        empty.session_id = None;
        let mut prompted = empty.clone();
        prompted.thread_id = ThreadId::new();
        let mut promoted = empty.clone();
        promoted.thread_id = ThreadId::new();
        store.update(cx, |store, cx| {
            for row in [&empty, &prompted, &promoted] {
                store.save(row.clone(), cx);
            }
        });
        cx.run_until_parked();
        let candidates =
            store.read_with(cx, |store, _| store.unarchived_draft_ids_matching(|_| true));
        assert_eq!(candidates.len(), 3);

        let prompt_key = prompted.thread_id.to_key_string();
        let prompt = serde_json::to_string(&vec![acp::ContentBlock::Text(acp::TextContent::new(
            "new prompt",
        ))])
        .unwrap();
        db.write({
            let prompt_key = prompt_key.clone();
            let prompt = prompt.clone();
            move |conn| {
                conn.exec_bound::<(&str, &str)>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_draft_prompts', ?1, ?2)")?((&prompt_key, &prompt))
            }
        }).await.unwrap();
        let mut session_row = promoted.clone();
        session_row.session_id = Some(acp::SessionId::new("promoted"));
        db.save(session_row.clone()).await.unwrap();

        store.update(cx, |store, _| store.prune_empty_drafts(candidates));
        cx.run_until_parked();
        let rows = db.list().unwrap();
        assert!(!rows.iter().any(|row| row.thread_id == empty.thread_id));
        assert!(rows.iter().any(|row| row.thread_id == prompted.thread_id));
        assert!(rows.iter().any(|row| row == &session_row));
        assert_eq!(
            db.select_row_bound::<&str, String>("SELECT value FROM scoped_kv_store WHERE namespace = 'agent_draft_prompts' AND key = ?1").unwrap()(&prompt_key).unwrap().as_deref(),
            Some(prompt.as_str())
        );
        store.read_with(cx, |store, _| {
            assert!(store.entry(empty.thread_id).is_none());
            assert!(store.entry(prompted.thread_id).is_some());
            assert!(store.entry(promoted.thread_id).is_some());
        });
    }

    #[gpui::test]
    async fn test_ephemeral_metadata_changes_do_not_persist(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/project", serde_json::json!({ "file.txt": "" }))
            .await;
        let project = Project::test(fs, [Path::new("/project")], cx).await;
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace = multi_workspace
            .read_with(cx, |mw, _| mw.workspace().clone())
            .unwrap();
        let mut vcx = VisualTestContext::from_window(multi_workspace.into(), cx);
        let panel = workspace.update_in(&mut vcx, |workspace, window, cx| {
            let panel = cx.new(|cx| crate::AgentPanel::new(workspace, window, cx));
            workspace.add_panel(panel.clone(), window, cx);
            panel
        });
        crate::test_support::open_draft_with_connection(
            &panel,
            StubAgentConnection::new(),
            &mut vcx,
        );
        let id = crate::test_support::active_thread_id(&panel, &vcx);
        let store = vcx.update(|_, cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(&vcx, |store, _| store.db.clone());
        let check = |vcx: &mut VisualTestContext| {
            vcx.run_until_parked();
            assert!(db.list().unwrap().iter().all(|row| row.thread_id != id));
            let before = store
                .read_with(vcx, |store, _| store.entry(id).cloned())
                .unwrap();
            store.update(vcx, |store, cx| {
                assert!(store.entry(id).is_some());
                assert!(store.ephemeral_drafts.contains(&id));
                let _ = store.reload(cx);
            });
            vcx.run_until_parked();
            assert!(store.read_with(vcx, |store, _| store.entry(id).is_some()
                && store.ephemeral_drafts.contains(&id)));
            assert_eq!(
                store.read_with(vcx, |store, _| store.entry(id).cloned()),
                Some(before)
            );
            assert!(db.list().unwrap().iter().all(|row| row.thread_id != id));
        };
        check(&mut vcx);
        let paths = PathList::new(&[Path::new("/working")]);
        store.update(&mut vcx, |store, cx| {
            store.update_working_directories(id, paths, cx)
        });
        check(&mut vcx);
        let paths = WorktreePaths::from_folder_paths(&PathList::new(&[Path::new("/worktree")]));
        store.update(&mut vcx, |store, cx| {
            store.update_worktree_paths(&[id], paths, cx)
        });
        check(&mut vcx);
        store.update(&mut vcx, |store, cx| {
            store.mutate_thread_paths(
                &[id],
                |paths| paths.add_path(Path::new("/main"), Path::new("/linked")),
                cx,
            )
        });
        check(&mut vcx);
        store.update(&mut vcx, |store, cx| store.archive(id, None, cx));
        check(&mut vcx);
        store.update(&mut vcx, |store, cx| {
            store.set_title_override(id, "User title".into(), cx)
        });
        check(&mut vcx);
        store.update(&mut vcx, |store, cx| store.unarchive(id, cx));
        check(&mut vcx);
        crate::test_support::type_draft_prompt(&panel, "content", &mut vcx);
        vcx.run_until_parked();
        vcx.executor()
            .advance_clock(crate::conversation_view::DRAFT_PROMPT_PERSIST_DEBOUNCE * 2);
        vcx.run_until_parked();
        assert!(db.list().unwrap().iter().any(|row| row.thread_id == id));
        assert!(!store.read_with(&vcx, |store, _| store.ephemeral_drafts.contains(&id)));
    }

    #[gpui::test]
    async fn test_prune_result_keeps_new_live_draft_content(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/project", serde_json::json!({ "file.txt": "" }))
            .await;
        let project = Project::test(fs, [Path::new("/project")], cx).await;
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace = multi_workspace
            .read_with(cx, |mw, _| mw.workspace().clone())
            .unwrap();
        let mut vcx = VisualTestContext::from_window(multi_workspace.into(), cx);
        let panel = workspace.update_in(&mut vcx, |workspace, window, cx| {
            let panel = cx.new(|cx| crate::AgentPanel::new(workspace, window, cx));
            workspace.add_panel(panel.clone(), window, cx);
            panel
        });
        crate::test_support::open_draft_with_connection(
            &panel,
            StubAgentConnection::new(),
            &mut vcx,
        );
        let thread_id = crate::test_support::active_thread_id(&panel, &vcx);
        let conversation = panel.read_with(&vcx, |panel, _| {
            panel.active_conversation_view().unwrap().downgrade()
        });
        let thread_view = panel.read_with(&vcx, |panel, cx| panel.active_thread_view(cx).unwrap());
        let editor = thread_view.read_with(&vcx, |view, _| view.message_editor.clone());
        let store = vcx.update(|_, cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(&vcx, |store, _| store.db.clone());
        let mut candidate = make_metadata("draft", "", Utc::now(), PathList::default());
        candidate.thread_id = thread_id;
        candidate.session_id = None;
        db.save(candidate.clone()).await.unwrap();
        assert!(db.prune_empty_draft(thread_id, false).await.unwrap());
        vcx.update(|window, cx| {
            store.update(cx, |store, _| {
                store.cache_thread_metadata(candidate.clone())
            });
            editor.update(cx, |editor, cx| editor.set_text("new content", window, cx));
            store.update(cx, |store, cx| {
                assert_eq!(store.entry(thread_id), Some(&candidate));
                store.finish_prune(&candidate, false, Some(&conversation), cx);
                assert_eq!(store.entry(thread_id), Some(&candidate));
            });
        });
        vcx.run_until_parked();
        vcx.executor()
            .advance_clock(crate::conversation_view::DRAFT_PROMPT_PERSIST_DEBOUNCE * 2);
        vcx.run_until_parked();
        assert!(store.read_with(&vcx, |store, _| store.entry(thread_id).is_some()));
        assert!(
            db.list()
                .unwrap()
                .iter()
                .any(|row| row.thread_id == thread_id)
        );
        assert!(vcx.update(|_, cx| crate::draft_prompt_store::read(thread_id, cx).is_some()));
    }

    fn setup_panel_with_project(
        project: Entity<Project>,
        cx: &mut TestAppContext,
    ) -> (Entity<crate::AgentPanel>, VisualTestContext) {
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project.clone(), window, cx));
        let workspace_entity = multi_workspace
            .read_with(cx, |mw, _cx| mw.workspace().clone())
            .unwrap();
        let mut vcx = VisualTestContext::from_window(multi_workspace.into(), cx);
        let panel = workspace_entity.update_in(&mut vcx, |workspace, window, cx| {
            cx.new(|cx| crate::AgentPanel::new(workspace, window, cx))
        });
        (panel, vcx)
    }

    fn clear_thread_metadata_remote_connection_backfill(cx: &mut TestAppContext) {
        let kvp = cx.update(|cx| KeyValueStore::global(cx));
        gpui::block_on(kvp.delete_kvp("thread-metadata-remote-connection-backfill".to_string()))
            .unwrap();
    }

    fn run_store_migrations(cx: &mut TestAppContext) {
        clear_thread_metadata_remote_connection_backfill(cx);
        cx.update(|cx| {
            let migration_task = migrate_thread_metadata(cx);
            migrate_thread_remote_connections(cx, migration_task);
        });
        cx.run_until_parked();
    }

    #[test]
    fn test_merged_archive_requires_every_row_archived() {
        for (left, right, expected) in [
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (true, true, true),
        ] {
            let mut owner = make_metadata("s", "owner", Utc::now(), PathList::default());
            let mut duplicate = make_metadata("s", "other", Utc::now(), PathList::default());
            owner.archived = left;
            duplicate.archived = right;
            owner.merge_session_state(&duplicate);
            assert_eq!(owner.archived, expected);
        }
    }

    #[test]
    fn test_import_thread_id_is_scoped_and_unambiguous() {
        let id = ThreadId::for_import("agent", None, "session");
        assert_eq!(id, ThreadId::for_import("agent", None, "session"));
        assert_ne!(id, ThreadId::for_import("other", None, "session"));
        assert_ne!(id, ThreadId::for_import("agent", Some("host"), "session"));
        assert_ne!(id, ThreadId::for_import("agent", Some(""), "session"));
        assert_ne!(
            ThreadId::for_import("ab", None, "c"),
            ThreadId::for_import("a", None, "bc")
        );
    }

    #[test]
    fn test_thread_metadata_title_prefers_override() {
        let mut metadata = make_metadata(
            "session-1",
            "Agent Generated Title",
            Utc::now(),
            PathList::default(),
        );
        metadata.title_override = Some("User Title".into());

        assert_eq!(metadata.title().as_deref(), Some("User Title"));
        assert_eq!(metadata.display_title().as_ref(), "User Title");

        metadata.title_override = None;
        assert_eq!(metadata.title().as_deref(), Some("Agent Generated Title"));
        assert_eq!(metadata.display_title().as_ref(), "Agent Generated Title");
    }

    #[gpui::test]
    async fn test_database_queue_keeps_fifo_order_across_thread_ids(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let db = store.read_with(cx, |store, _| store.db.clone());
        let first = make_metadata("session", "first", Utc::now(), PathList::default());
        let second = make_metadata("session", "second", Utc::now(), PathList::default());
        let first_id = first.thread_id;
        let second_id = second.thread_id;
        store.update(cx, |store, cx| {
            store.save(first, cx);
            store.delete(first_id, cx);
            store.save(second, cx);
        });
        cx.run_until_parked();
        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].thread_id, second_id);
        assert!(db.list_aliases().unwrap().is_empty());
    }

    #[gpui::test]
    async fn test_alias_save_does_not_resurrect_deleted_canonical(cx: &mut TestAppContext) {
        init_test(cx);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_ALIAS_DELETED",
        )));
        let owner = make_metadata("same", "owner", Utc::now(), PathList::default());
        let duplicate = make_metadata("same", "duplicate", Utc::now(), PathList::default());
        let old_id = duplicate.thread_id;
        let canonical_id = owner.thread_id;
        db.save(owner.clone()).await.unwrap();
        db.save(duplicate.clone()).await.unwrap();
        let store = cx.update(|cx| cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)));
        cx.run_until_parked();
        store.read_with(cx, |store, _| {
            assert_eq!(store.entry(old_id).unwrap().thread_id, canonical_id);
            assert_eq!(store.resolve_thread_id(old_id), canonical_id);
        });
        store.update(cx, |store, cx| store.archive(old_id, None, cx));
        cx.run_until_parked();
        assert!(db.list().unwrap()[0].archived);
        store.update(cx, |store, cx| store.unarchive(old_id, cx));
        cx.run_until_parked();
        assert!(!db.list().unwrap()[0].archived);
        db.delete(canonical_id).await.unwrap();
        store.update(cx, |store, cx| store.save(duplicate.clone(), cx));
        cx.run_until_parked();
        assert!(db.save(duplicate).await.unwrap().is_none());
        assert!(db.save(owner).await.unwrap().is_none());
        assert!(db.list().unwrap().is_empty());
        assert!(store.read_with(cx, |store, _| store.entry(old_id).is_none()));
    }

    #[gpui::test]
    async fn test_cached_binding_survives_null_save(cx: &mut TestAppContext) {
        init_test(cx);
        let mut metadata = make_metadata("bound", "title", Utc::now(), PathList::default());
        let id = metadata.thread_id;
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| {
                store.save(metadata.clone(), cx);
                metadata.session_id = None;
                store.save(metadata, cx);
                assert_eq!(
                    store.entry(id).unwrap().session_id,
                    Some(acp::SessionId::new("bound"))
                );
            });
        });
        cx.run_until_parked();
    }

    #[gpui::test]
    async fn test_session_index_drops_replaced_binding(cx: &mut TestAppContext) {
        init_test(cx);
        let mut metadata = make_metadata("old", "title", Utc::now(), PathList::default());
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| {
                store.save(metadata.clone(), cx);
                metadata.session_id = Some(acp::SessionId::new("new"));
                store.save(metadata, cx);
                assert!(
                    store
                        .entry_by_session(&acp::SessionId::new("old"))
                        .is_none()
                );
                assert!(
                    store
                        .entry_by_session(&acp::SessionId::new("new"))
                        .is_some()
                );
            });
        });
        cx.run_until_parked();
    }

    #[gpui::test]
    async fn test_stale_draft_save_keeps_existing_binding_in_cache(cx: &mut TestAppContext) {
        init_test(cx);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_STALE_DRAFT",
        )));
        let store = cx.update(|cx| cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)));
        cx.run_until_parked();
        let mut metadata = make_metadata("bound", "title", Utc::now(), PathList::default());
        let id = metadata.thread_id;
        metadata.title_override = Some("Saved title".into());
        metadata.archived = true;
        db.save(metadata.clone()).await.unwrap();
        metadata.session_id = None;
        metadata.title_override = None;
        metadata.archived = false;
        store.update(cx, |store, cx| store.save(metadata.clone(), cx));
        cx.run_until_parked();
        let persisted = db
            .list()
            .unwrap()
            .into_iter()
            .find(|row| row.thread_id == id)
            .unwrap();
        assert!(persisted.archived);
        store.read_with(cx, |store, _| {
            let entry = store.entry(id).unwrap();
            assert_eq!(entry.session_id, Some(acp::SessionId::new("bound")));
            assert_eq!(entry.title_override.as_deref(), Some("Saved title"));
            assert!(entry.archived);
        });
        store.update(cx, |store, cx| store.save(metadata, cx));
        cx.run_until_parked();
        assert!(
            db.list()
                .unwrap()
                .iter()
                .find(|row| row.thread_id == id)
                .unwrap()
                .archived
        );
        assert!(store.read_with(cx, |store, _| store.entry(id).unwrap().archived));
    }

    #[gpui::test]
    async fn test_refresh_missing_discovers_other_store_session(cx: &mut TestAppContext) {
        init_test(cx);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_IMPORT_RECHECK",
        )));
        let (first, second) = cx.update(|cx| {
            (
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
            )
        });
        cx.run_until_parked();
        let metadata = make_metadata("shared", "first", Utc::now(), PathList::default());
        let id = metadata.thread_id;
        first.update(cx, |store, cx| store.save(metadata, cx));
        cx.run_until_parked();
        assert!(second.read_with(cx, |store, _| store.entry(id).is_none()));
        second.update(cx, |store, cx| store.refresh_missing_from_db(cx).unwrap());
        assert!(second.read_with(cx, |store, _| store.entry(id).is_some()));
    }

    #[gpui::test]
    async fn test_stale_import_of_same_id_preserves_user_state(cx: &mut TestAppContext) {
        init_test(cx);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_TWO_IMPORTS",
        )));
        let (first, second) = cx.update(|cx| {
            (
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
            )
        });
        cx.run_until_parked();
        let mut imported = make_metadata("shared", "agent", Utc::now(), PathList::default());
        imported.thread_id = ThreadId::for_import(imported.agent_id.as_ref(), None, "shared");
        let id = imported.thread_id;
        first.update(cx, |store, cx| store.save_import(imported.clone(), cx));
        cx.run_until_parked();
        first.update(cx, |store, cx| {
            store.set_title_override(id, "User title".into(), cx)
        });
        cx.run_until_parked();
        second.update(cx, |store, cx| store.save_import(imported, cx));
        cx.run_until_parked();
        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title_override.as_deref(), Some("User title"));
        second.read_with(cx, |store, _| {
            assert_eq!(
                store.entry(id).unwrap().title_override.as_deref(),
                Some("User title")
            );
        });
    }

    #[gpui::test]
    async fn test_stale_store_reconciles_duplicate_session(cx: &mut TestAppContext) {
        init_test(cx);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_TWO_STORES",
        )));
        let (first, second) = cx.update(|cx| {
            (
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
                cx.new(|cx| ThreadMetadataStore::new(db.clone(), cx)),
            )
        });
        cx.run_until_parked();
        let original = make_metadata("shared", "first", Utc::now(), PathList::default());
        let original_id = original.thread_id;
        let duplicate = make_metadata("shared", "second", Utc::now(), PathList::default());
        let duplicate_id = duplicate.thread_id;
        first.update(cx, |store, cx| store.save(original, cx));
        cx.run_until_parked();
        second.update(cx, |store, cx| store.save(duplicate, cx));
        cx.run_until_parked();
        assert_eq!(db.list().unwrap().len(), 1);
        second.read_with(cx, |store, _| {
            assert!(!store.threads.contains_key(&duplicate_id));
            assert_eq!(store.entry(duplicate_id).unwrap().thread_id, original_id);
            assert!(store.entry(original_id).is_some());
        });
    }

    #[gpui::test]
    async fn test_session_identity_normalizes_remote_options(_cx: &mut TestAppContext) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_NORMALIZED_REMOTE",
        )));
        let mut first = make_metadata("same", "first", Utc::now(), PathList::default());
        first.remote_connection =
            Some(RemoteConnectionOptions::Ssh(remote::SshConnectionOptions {
                host: "example.com".into(),
                nickname: Some("first".into()),
                ..Default::default()
            }));
        let mut second = first.clone();
        second.thread_id = ThreadId::new();
        if let Some(RemoteConnectionOptions::Ssh(options)) = &mut second.remote_connection {
            options.nickname = Some("second".into());
        }
        db.save(first).await.unwrap();
        db.save(second).await.unwrap();
        assert_eq!(db.list().unwrap().len(), 1);
    }

    #[gpui::test]
    async fn test_session_identity_distinguishes_agents_and_remote_hosts(_cx: &mut TestAppContext) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_DISTINCT_SESSION_SOURCES",
        )));
        let local = make_metadata("same", "local", Utc::now(), PathList::default());
        let mut agent = make_metadata("same", "agent", Utc::now(), PathList::default());
        agent.agent_id = AgentId::new("another-agent");
        let mut first_host = make_metadata("same", "first", Utc::now(), PathList::default());
        first_host.remote_connection = Some(RemoteConnectionOptions::Wsl(WslConnectionOptions {
            distro_name: "first".into(),
            user: None,
        }));
        let mut second_host = first_host.clone();
        second_host.thread_id = ThreadId::new();
        second_host.remote_connection = Some(RemoteConnectionOptions::Wsl(WslConnectionOptions {
            distro_name: "second".into(),
            user: None,
        }));
        for row in [local, agent, first_host, second_host] {
            db.save(row).await.unwrap();
        }
        assert_eq!(db.list().unwrap().len(), 4);
        let duplicate = ThreadId::new();
        assert!(db.write(move |conn| {
            conn.exec_bound::<ThreadId>("INSERT INTO sidebar_threads(thread_id, session_id, title, updated_at, session_remote_key) VALUES (?1, 'same', 'duplicate', '2025-01-01T00:00:00Z', '')")?(duplicate)
        }).await.is_err());
    }

    #[gpui::test]
    async fn test_session_identity_migration_merges_existing_duplicates(_cx: &mut TestAppContext) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_MIGRATE_SESSION_IDENTITIES",
        )));
        let first = ThreadId::new();
        let second = ThreadId::new();
        db.write(move |conn| {
            conn.exec("CREATE TABLE scoped_kv_store(namespace TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(namespace, key)) STRICT")?()?;
            conn.exec("INSERT INTO archived_git_worktrees(id, worktree_path, main_repo_path) VALUES (1, '/worktree', '/main')")?()?;
            conn.exec_bound::<ThreadId>("INSERT INTO thread_archived_worktrees(thread_id, archived_worktree_id) VALUES (?1, 1)")?(first)?;
            conn.exec_bound::<String>("INSERT INTO scoped_kv_store(namespace, key, value) VALUES ('agent_draft_prompts', ?1, 'draft')")?(first.to_key_string())?;
            conn.exec_bound::<(ThreadId, ThreadId)>(
                "INSERT INTO sidebar_threads(thread_id, session_id, title, updated_at, archived, title_override, folder_paths, folder_paths_order, main_worktree_paths, main_worktree_paths_order) VALUES (?1, 'same', 'first', '2025-01-01T00:00:00Z', 1, 'User title', '/first', '0', '/first', '0'), (?2, 'same', 'second', '2025-01-02T00:00:00Z', 0, 'Owner title', '/second', '0', '/second', '0')",
            )?((first, second))
        }).await.unwrap();
        db.ensure_session_identity().await.unwrap();
        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title_override.as_deref(), Some("Owner title"));
        let backed_up_title = db.select_row_bound::<ThreadId, String>(
            "SELECT DISTINCT json_extract(metadata, '$.title_override') FROM sidebar_thread_merge_backups WHERE thread_id = ?1",
        ).unwrap()(first).unwrap();
        assert_eq!(backed_up_title.as_deref(), Some("User title"));
        assert!(!rows[0].archived);
        assert_eq!(
            rows[0].folder_paths().paths(),
            &[PathBuf::from("/first"), PathBuf::from("/second")]
        );
        assert_eq!(rows[0].main_worktree_paths(), rows[0].folder_paths());
        let links = db
            .select_row_bound::<ThreadId, i64>(
                "SELECT COUNT(*) FROM thread_archived_worktrees WHERE thread_id = ?1",
            )
            .unwrap()(rows[0].thread_id)
        .unwrap();
        assert_eq!(links, Some(1));
        let prompt = db.select_row_bound::<String, String>("SELECT value FROM scoped_kv_store WHERE namespace = 'agent_draft_prompts' AND key = ?1").unwrap()(rows[0].thread_id.to_key_string()).unwrap();
        assert_eq!(prompt.as_deref(), Some("draft"));
        let index_exists = db.select_row::<i64>("SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND name = 'sidebar_threads_session_identity'").unwrap()().unwrap();
        assert_eq!(index_exists, Some(1));
    }

    #[gpui::test]
    async fn test_duplicate_merge_preserves_persisted_state_missing_from_stale_cache(
        _cx: &mut TestAppContext,
    ) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_STALE_MERGE_STATE",
        )));
        let owner = make_metadata("session", "owner", Utc::now(), PathList::default());
        db.save(owner).await.unwrap();
        let mut stale = make_metadata("session", "draft", Utc::now(), PathList::default());
        let mut persisted = stale.clone();
        persisted.session_id = None;
        persisted.title_override = Some("Saved title".into());
        db.save(persisted).await.unwrap();
        stale.title_override = None;
        db.save(stale).await.unwrap();
        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title_override.as_deref(), Some("Saved title"));
    }

    #[gpui::test]
    async fn test_import_with_stale_duplicate_id_keeps_archived_user_state(
        _cx: &mut TestAppContext,
    ) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_STALE_IMPORT_ARCHIVE",
        )));
        let mut owner = make_metadata("session", "owner", Utc::now(), PathList::default());
        owner.archived = true;
        owner.title_override = Some("User title".into());
        db.save(owner).await.unwrap();
        let duplicate = make_metadata("session", "agent", Utc::now(), PathList::default());
        db.save_import(duplicate).await.unwrap();
        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].archived);
        assert_eq!(rows[0].title_override.as_deref(), Some("User title"));
    }

    #[gpui::test]
    async fn test_database_merges_duplicate_session_user_state(_cx: &mut TestAppContext) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_MERGE_SESSION",
        )));
        let mut original = make_metadata("session-1", "First", Utc::now(), PathList::default());
        original.title_override = Some("User title".into());
        original.archived = true;
        original.interacted_at = Some(Utc::now());
        let original_id = original.thread_id;
        db.save(original.clone()).await.unwrap();

        let mut duplicate = make_metadata("session-1", "Second", Utc::now(), PathList::default());
        duplicate.title_override = Some("Other title".into());
        let duplicate_id = duplicate.thread_id;
        db.save(duplicate.clone()).await.unwrap();
        duplicate.session_id = None;
        db.save(duplicate).await.unwrap();

        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].thread_id, original_id);
        assert_eq!(rows[0].title_override, original.title_override);
        assert_eq!(rows[0].interacted_at, original.interacted_at);
        assert!(!rows[0].archived);
        let other_title = db.select_row_bound::<ThreadId, String>(
            "SELECT DISTINCT json_extract(metadata, '$.title_override') FROM sidebar_thread_merge_backups WHERE thread_id = ?1 AND json_extract(metadata, '$.title_override') IS NOT NULL",
        ).unwrap()(duplicate_id).unwrap();
        assert_eq!(other_title.as_deref(), Some("Other title"));
    }

    #[gpui::test]
    async fn test_database_does_not_clear_bound_session(_cx: &mut TestAppContext) {
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_KEEP_BOUND_SESSION",
        )));
        let mut metadata = make_metadata("session-1", "title", Utc::now(), PathList::default());
        db.save(metadata.clone()).await.unwrap();
        metadata.session_id = None;
        db.save(metadata).await.unwrap();
        assert_eq!(
            db.list().unwrap()[0].session_id,
            Some(acp::SessionId::new("session-1"))
        );
    }

    #[gpui::test]
    async fn test_database_preserves_legacy_session_ids(_cx: &mut TestAppContext) {
        let legacy_session_id = acp_v1::SessionId::new("legacy/session:opaque-☃");
        let thread_id = ThreadId::new();
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            "THREAD_METADATA_DB_LEGACY_SESSION_IDS",
        )));

        db.write({
            let session_id = legacy_session_id.0.clone();
            move |connection| {
                connection.exec_bound::<(ThreadId, Arc<str>)>(
                    "INSERT INTO sidebar_threads \
                     (thread_id, session_id, title, updated_at, archived) \
                     VALUES (?1, ?2, 'Legacy thread', '2025-01-15T10:00:00Z', 0)",
                )?((thread_id, session_id))
            }
        })
        .await
        .expect("legacy session should be stored as plain text");

        let mut metadata = db
            .list()
            .expect("legacy metadata should load")
            .pop()
            .expect("legacy thread should exist");
        assert_eq!(
            metadata.session_id,
            Some(acp::SessionId::new(legacy_session_id.0.clone()))
        );
        assert_eq!(metadata.thread_id, thread_id);

        metadata.title_override = Some("Renamed legacy thread".into());
        db.save(metadata)
            .await
            .expect("v2 session metadata should save");
        let stored_session_id = db
            .select_row_bound::<ThreadId, Arc<str>>(
                "SELECT session_id FROM sidebar_threads WHERE thread_id = ?1",
            )
            .expect("session ID query should prepare")(thread_id)
        .expect("session ID query should succeed")
        .expect("stored session ID should exist");
        assert_eq!(acp_v1::SessionId::new(stored_session_id), legacy_session_id);
    }

    #[gpui::test]
    async fn test_database_round_trips_title_override(_cx: &mut TestAppContext) {
        let now = Utc::now();
        let mut metadata = make_metadata(
            "session-1",
            "Agent Generated Title",
            now,
            PathList::new(&[Path::new("/project-a")]),
        );
        metadata.title_override = Some("User Title".into());

        let thread = std::thread::current();
        let test_name = thread.name().unwrap_or("unknown_test");
        let db_name = format!("THREAD_METADATA_DB_{}", test_name);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            &db_name,
        )));

        db.save(metadata).await.unwrap();

        let rows = db.list().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title.as_deref(), Some("Agent Generated Title"));
        assert_eq!(rows[0].title_override.as_deref(), Some("User Title"));
        assert_eq!(rows[0].title().as_deref(), Some("User Title"));
    }

    #[gpui::test]
    async fn test_store_set_title_override_updates_cached_metadata(cx: &mut TestAppContext) {
        init_test(cx);

        let metadata = make_metadata(
            "session-1",
            "Agent Generated Title",
            Utc::now(),
            PathList::default(),
        );
        let thread_id = metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata, cx);
                store.set_title_override(thread_id, "User Title".into(), cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);
            let metadata = store.entry(thread_id).expect("metadata should be cached");
            assert_eq!(metadata.title.as_deref(), Some("Agent Generated Title"));
            assert_eq!(metadata.title_override.as_deref(), Some("User Title"));
            assert_eq!(metadata.display_title().as_ref(), "User Title");
        });
    }

    #[gpui::test]
    async fn test_store_set_generated_title_clears_title_override(cx: &mut TestAppContext) {
        init_test(cx);

        let mut metadata = make_metadata(
            "session-1",
            "Old Generated Title",
            Utc::now(),
            PathList::default(),
        );
        metadata.title_override = Some("User Title".into());
        let thread_id = metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata, cx);
                store.set_generated_title(thread_id, "New Generated Title".into(), cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);
            let metadata = store.entry(thread_id).expect("metadata should be cached");
            assert_eq!(metadata.title.as_deref(), Some("New Generated Title"));
            assert_eq!(metadata.title_override, None);
            assert_eq!(metadata.display_title().as_ref(), "New Generated Title");
        });
    }

    #[gpui::test]
    async fn test_store_initializes_cache_from_database(cx: &mut TestAppContext) {
        let first_paths = PathList::new(&[Path::new("/project-a")]);
        let second_paths = PathList::new(&[Path::new("/project-b")]);
        let now = Utc::now();
        let older = now - chrono::Duration::seconds(1);

        let thread = std::thread::current();
        let test_name = thread.name().unwrap_or("unknown_test");
        let db_name = format!("THREAD_METADATA_DB_{}", test_name);
        let db = ThreadMetadataDb(gpui::block_on(db::open_test_db::<ThreadMetadataDb>(
            &db_name,
        )));

        db.save(make_metadata(
            "session-1",
            "First Thread",
            now,
            first_paths.clone(),
        ))
        .await
        .unwrap();
        db.save(make_metadata(
            "session-2",
            "Second Thread",
            older,
            second_paths.clone(),
        ))
        .await
        .unwrap();

        cx.update(|cx| {
            let settings_store = settings::SettingsStore::test(cx);
            cx.set_global(settings_store);
            ThreadMetadataStore::init_global(cx);
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            assert_eq!(store.entry_ids().count(), 2);
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-1"))
                    .is_some()
            );
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-2"))
                    .is_some()
            );

            let first_path_entries: Vec<_> = store
                .entries_for_path(&first_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(first_path_entries, vec!["session-1"]);

            let second_path_entries: Vec<_> = store
                .entries_for_path(&second_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(second_path_entries, vec!["session-2"]);
        });
    }

    #[gpui::test]
    async fn test_store_cache_updates_after_save_and_delete(cx: &mut TestAppContext) {
        init_test(cx);

        let first_paths = PathList::new(&[Path::new("/project-a")]);
        let second_paths = PathList::new(&[Path::new("/project-b")]);
        let initial_time = Utc::now();
        let updated_time = initial_time + chrono::Duration::seconds(1);

        let initial_metadata = make_metadata(
            "session-1",
            "First Thread",
            initial_time,
            first_paths.clone(),
        );
        let session1_thread_id = initial_metadata.thread_id;

        let second_metadata = make_metadata(
            "session-2",
            "Second Thread",
            initial_time,
            second_paths.clone(),
        );
        let session2_thread_id = second_metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(initial_metadata, cx);
                store.save(second_metadata, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let first_path_entries: Vec<_> = store
                .entries_for_path(&first_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(first_path_entries, vec!["session-1"]);

            let second_path_entries: Vec<_> = store
                .entries_for_path(&second_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(second_path_entries, vec!["session-2"]);
        });

        let moved_metadata = ThreadMetadata {
            thread_id: session1_thread_id,
            session_id: Some(acp::SessionId::new("session-1")),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: Some("First Thread".into()),
            title_override: None,
            updated_at: updated_time,
            created_at: Some(updated_time),
            interacted_at: None,
            worktree_paths: WorktreePaths::from_folder_paths(&second_paths),
            remote_connection: None,
            archived: false,
        };

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(moved_metadata, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            assert_eq!(store.entry_ids().count(), 2);
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-1"))
                    .is_some()
            );
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-2"))
                    .is_some()
            );

            let first_path_entries: Vec<_> = store
                .entries_for_path(&first_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert!(first_path_entries.is_empty());

            let second_path_entries: Vec<_> = store
                .entries_for_path(&second_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(second_path_entries.len(), 2);
            assert!(second_path_entries.contains(&"session-1".to_string()));
            assert!(second_path_entries.contains(&"session-2".to_string()));
        });

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.delete(session2_thread_id, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            assert_eq!(store.entry_ids().count(), 1);

            let second_path_entries: Vec<_> = store
                .entries_for_path(&second_paths, None)
                .filter_map(|entry| entry.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(second_path_entries, vec!["session-1"]);
        });
    }

    #[gpui::test]
    async fn test_migrate_thread_metadata_migrates_only_missing_threads(cx: &mut TestAppContext) {
        init_test(cx);

        let project_a_paths = PathList::new(&[Path::new("/project-a")]);
        let project_b_paths = PathList::new(&[Path::new("/project-b")]);
        let now = Utc::now();

        let existing_metadata = ThreadMetadata {
            thread_id: ThreadId::new(),
            session_id: Some(acp::SessionId::new("a-session-0")),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: Some("Existing Metadata".into()),
            title_override: None,
            updated_at: now - chrono::Duration::seconds(10),
            created_at: Some(now - chrono::Duration::seconds(10)),
            interacted_at: None,
            worktree_paths: WorktreePaths::from_folder_paths(&project_a_paths),
            remote_connection: None,
            archived: false,
        };

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(existing_metadata, cx);
            });
        });
        cx.run_until_parked();

        let threads_to_save = vec![
            (
                "a-session-0",
                "Thread A0 From Native Store",
                project_a_paths.clone(),
                now,
            ),
            (
                "a-session-1",
                "Thread A1",
                project_a_paths.clone(),
                now + chrono::Duration::seconds(1),
            ),
            (
                "b-session-0",
                "Thread B0",
                project_b_paths.clone(),
                now + chrono::Duration::seconds(2),
            ),
            (
                "projectless",
                "Projectless",
                PathList::default(),
                now + chrono::Duration::seconds(3),
            ),
        ];

        for (session_id, title, paths, updated_at) in &threads_to_save {
            let save_task = cx.update(|cx| {
                let thread_store = ThreadStore::global(cx);
                let session_id = session_id.to_string();
                let title = title.to_string();
                let paths = paths.clone();
                thread_store.update(cx, |store, cx| {
                    store.save_thread(
                        acp::SessionId::new(session_id),
                        make_db_thread(&title, *updated_at),
                        paths,
                        cx,
                    )
                })
            });
            save_task.await.unwrap();
            cx.run_until_parked();
        }

        run_store_migrations(cx);

        let list = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.read(cx).entries().cloned().collect::<Vec<_>>()
        });

        assert_eq!(list.len(), 4);
        assert!(
            list.iter()
                .all(|metadata| metadata.agent_id.as_ref() == agent::ZED_AGENT_ID.as_ref())
        );

        let existing_metadata = list
            .iter()
            .find(|metadata| {
                metadata
                    .session_id
                    .as_ref()
                    .is_some_and(|s| s.0.as_ref() == "a-session-0")
            })
            .unwrap();
        assert_eq!(existing_metadata.display_title(), "Existing Metadata");
        assert!(!existing_metadata.archived);

        let migrated_session_ids: Vec<_> = list
            .iter()
            .filter_map(|metadata| metadata.session_id.as_ref().map(|s| s.0.to_string()))
            .collect();
        assert!(migrated_session_ids.iter().any(|s| s == "a-session-1"));
        assert!(migrated_session_ids.iter().any(|s| s == "b-session-0"));
        assert!(migrated_session_ids.iter().any(|s| s == "projectless"));

        // The per-batch top-5 rescue applies: each migrated thread that has
        // a project becomes the most-recent-in-its-project within this batch
        // and is unarchived. Only the projectless thread stays archived,
        // because the rescue only applies to threads with a folder path.
        let migrated_by_session: HashMap<String, &ThreadMetadata> = list
            .iter()
            .filter_map(|metadata| {
                let session_id = metadata.session_id.as_ref()?.0.to_string();
                (session_id != "a-session-0").then_some((session_id, metadata))
            })
            .collect();
        assert!(!migrated_by_session["a-session-1"].archived);
        assert!(!migrated_by_session["b-session-0"].archived);
        assert!(migrated_by_session["projectless"].archived);
    }

    #[gpui::test]
    async fn test_migrate_thread_metadata_noops_when_all_threads_already_exist(
        cx: &mut TestAppContext,
    ) {
        init_test(cx);

        let project_paths = PathList::new(&[Path::new("/project-a")]);
        let existing_updated_at = Utc::now();

        let existing_metadata = ThreadMetadata {
            thread_id: ThreadId::new(),
            session_id: Some(acp::SessionId::new("existing-session")),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: Some("Existing Metadata".into()),
            title_override: None,
            updated_at: existing_updated_at,
            created_at: Some(existing_updated_at),
            interacted_at: None,
            worktree_paths: WorktreePaths::from_folder_paths(&project_paths),
            remote_connection: None,
            archived: false,
        };

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(existing_metadata, cx);
            });
        });
        cx.run_until_parked();

        let save_task = cx.update(|cx| {
            let thread_store = ThreadStore::global(cx);
            thread_store.update(cx, |store, cx| {
                store.save_thread(
                    acp::SessionId::new("existing-session"),
                    make_db_thread(
                        "Updated Native Thread Title",
                        existing_updated_at + chrono::Duration::seconds(1),
                    ),
                    project_paths.clone(),
                    cx,
                )
            })
        });
        save_task.await.unwrap();
        cx.run_until_parked();

        run_store_migrations(cx);

        let list = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.read(cx).entries().cloned().collect::<Vec<_>>()
        });

        assert_eq!(list.len(), 1);
        assert_eq!(
            list[0].session_id.as_ref().unwrap().0.as_ref(),
            "existing-session"
        );
    }

    #[gpui::test]
    async fn test_deleting_one_of_two_threads_of_a_session_id_keeps_the_other_indexed(
        cx: &mut TestAppContext,
    ) {
        init_test(cx);
        let folder_paths = PathList::new(&[Path::new("/project")]);
        let here = make_metadata("shared", "Here", Utc::now(), folder_paths.clone());
        let there = ThreadMetadata {
            title: Some("There".into()),
            remote_connection: Some(RemoteConnectionOptions::Wsl(WslConnectionOptions {
                distro_name: "Ubuntu".to_string(),
                user: None,
            })),
            ..make_metadata("shared", "There", Utc::now(), folder_paths)
        };
        let (here_id, there_id) = (here.thread_id, there.thread_id);
        let indexed = |cx: &mut TestAppContext| {
            cx.update(|cx| {
                ThreadMetadataStore::global(cx)
                    .read(cx)
                    .entry_by_session(&acp::SessionId::new("shared"))
                    .map(|thread| thread.thread_id)
            })
        };
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| {
                store.save(here, cx);
                store.save(there, cx);
            })
        });
        cx.run_until_parked();
        assert_eq!(indexed(cx), Some(there_id));

        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| store.delete(there_id, cx))
        });
        cx.run_until_parked();
        assert_eq!(indexed(cx), Some(here_id));

        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| store.delete(here_id, cx))
        });
        cx.run_until_parked();
        assert_eq!(indexed(cx), None);
    }

    #[gpui::test]
    async fn test_migrate_thread_remote_connections_backfills_from_workspace_db(
        cx: &mut TestAppContext,
    ) {
        cx.update(|cx| cx.set_global(db::AppDatabase::test_new()));
        init_test(cx);

        let folder_paths = PathList::new(&[Path::new("/remote-project")]);
        let updated_at = Utc::now();
        let metadata = make_metadata(
            "remote-session",
            "Remote Thread",
            updated_at,
            folder_paths.clone(),
        );

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata, cx);
            });
        });
        cx.run_until_parked();

        let workspace_db = cx.update(|cx| WorkspaceDb::global(cx));
        let workspace_id = workspace_db.next_id().await.unwrap();
        let serialized_paths = folder_paths.serialize();
        let remote_connection_id = 1_i64;
        workspace_db
            .write(move |conn| {
                let mut stmt = Statement::prepare(
                    conn,
                    "INSERT INTO remote_connections(id, kind, user, distro) VALUES (?1, ?2, ?3, ?4)",
                )?;
                let mut next_index = stmt.bind(&remote_connection_id, 1)?;
                next_index = stmt.bind(&"wsl", next_index)?;
                next_index = stmt.bind(&Some("anth".to_string()), next_index)?;
                stmt.bind(&Some("Ubuntu".to_string()), next_index)?;
                stmt.exec()?;

                let mut stmt = Statement::prepare(
                    conn,
                    "UPDATE workspaces SET paths = ?2, paths_order = ?3, remote_connection_id = ?4, timestamp = CURRENT_TIMESTAMP WHERE workspace_id = ?1",
                )?;
                let mut next_index = stmt.bind(&workspace_id, 1)?;
                next_index = stmt.bind(&serialized_paths.paths, next_index)?;
                next_index = stmt.bind(&serialized_paths.order, next_index)?;
                stmt.bind(&Some(remote_connection_id as i32), next_index)?;
                stmt.exec()
            })
            .await
            .unwrap();

        clear_thread_metadata_remote_connection_backfill(cx);
        cx.update(|cx| {
            migrate_thread_remote_connections(cx, Task::ready(Ok(())));
        });
        cx.run_until_parked();

        let metadata = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store
                .read(cx)
                .entry_by_session(&acp::SessionId::new("remote-session"))
                .cloned()
                .expect("expected migrated metadata row")
        });

        assert_eq!(
            metadata.remote_connection,
            Some(RemoteConnectionOptions::Wsl(WslConnectionOptions {
                distro_name: "Ubuntu".to_string(),
                user: Some("anth".to_string()),
            }))
        );
    }

    #[gpui::test]
    async fn test_migrate_thread_metadata_archives_beyond_five_most_recent_per_project(
        cx: &mut TestAppContext,
    ) {
        init_test(cx);

        let project_a_paths = PathList::new(&[Path::new("/project-a")]);
        let project_b_paths = PathList::new(&[Path::new("/project-b")]);
        let now = Utc::now();

        // Create 7 threads for project A and 3 for project B
        let mut threads_to_save = Vec::new();
        for i in 0..7 {
            threads_to_save.push((
                format!("a-session-{i}"),
                format!("Thread A{i}"),
                project_a_paths.clone(),
                now + chrono::Duration::seconds(i as i64),
            ));
        }
        for i in 0..3 {
            threads_to_save.push((
                format!("b-session-{i}"),
                format!("Thread B{i}"),
                project_b_paths.clone(),
                now + chrono::Duration::seconds(i as i64),
            ));
        }

        for (session_id, title, paths, updated_at) in &threads_to_save {
            let save_task = cx.update(|cx| {
                let thread_store = ThreadStore::global(cx);
                let session_id = session_id.to_string();
                let title = title.to_string();
                let paths = paths.clone();
                thread_store.update(cx, |store, cx| {
                    store.save_thread(
                        acp::SessionId::new(session_id),
                        make_db_thread(&title, *updated_at),
                        paths,
                        cx,
                    )
                })
            });
            save_task.await.unwrap();
            cx.run_until_parked();
        }

        run_store_migrations(cx);

        let list = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.read(cx).entries().cloned().collect::<Vec<_>>()
        });

        assert_eq!(list.len(), 10);

        // Project A: 5 most recent should be unarchived, 2 oldest should be archived
        let mut project_a_entries: Vec<_> = list
            .iter()
            .filter(|m| *m.folder_paths() == project_a_paths)
            .collect();
        assert_eq!(project_a_entries.len(), 7);
        project_a_entries.sort_by_key(|entry| std::cmp::Reverse(entry.updated_at));

        for entry in &project_a_entries[..5] {
            assert!(
                !entry.archived,
                "Expected {:?} to be unarchived (top 5 most recent)",
                entry.session_id
            );
        }
        for entry in &project_a_entries[5..] {
            assert!(
                entry.archived,
                "Expected {:?} to be archived (older than top 5)",
                entry.session_id
            );
        }

        // Project B: all 3 should be unarchived (under the limit)
        let project_b_entries: Vec<_> = list
            .iter()
            .filter(|m| *m.folder_paths() == project_b_paths)
            .collect();
        assert_eq!(project_b_entries.len(), 3);
        assert!(project_b_entries.iter().all(|m| !m.archived));
    }

    // Regression test for the race between `ThreadStore::reload` and
    // `migrate_thread_metadata`. `ThreadStore::new` constructs with an empty
    // in-memory cache and kicks off `reload()` as a fire-and-forget task. If
    // `migrate_thread_metadata` reads `ThreadStore::entries()` before that
    // reload completes, it observes an empty iterator and no-ops, even though
    // the on-disk legacy DB has threads to migrate. In production this
    // manifests as "my old threads disappeared after upgrading": the threads
    // are still in the legacy `threads.db`, but never make it into
    // `sidebar_threads`, so the new sidebar UI can't see them.
    #[gpui::test]
    async fn test_migration_awaits_thread_store_reload(cx: &mut TestAppContext) {
        init_test(cx);

        // Seed the legacy threads DB via the ThreadStore (the only public
        // save path in this crate), then park to make sure the rows are on
        // disk and `ThreadStore`'s in-memory cache is populated.
        let project_paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();
        for i in 0..3 {
            let save_task = cx.update(|cx| {
                let thread_store = ThreadStore::global(cx);
                let session_id = format!("legacy-session-{i}");
                let title = format!("Legacy Thread {i}");
                let updated_at = now + chrono::Duration::seconds(i as i64);
                let paths = project_paths.clone();
                thread_store.update(cx, |store, cx| {
                    store.save_thread(
                        acp::SessionId::new(session_id),
                        make_db_thread(&title, updated_at),
                        paths,
                        cx,
                    )
                })
            });
            save_task.await.unwrap();
            cx.run_until_parked();
        }

        // Re-initialize `ThreadStore` so its in-memory cache is freshly empty
        // and a new async `reload` task is kicked off. This reproduces the
        // cold-boot state where the migration runs before the store has
        // populated itself from disk. The on-disk legacy DB still has the
        // three threads we saved above.
        cx.update(|cx| ThreadStore::init_global(cx));

        // Crucially: do NOT run_until_parked here. If we parked, the reload
        // would complete, ThreadStore::entries() would return the 3 rows, and
        // the race would be hidden. We want the migration to run with
        // `ThreadStore::entries()` still returning an empty iterator.
        run_store_migrations(cx);

        let list = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.read(cx).entries().cloned().collect::<Vec<_>>()
        });

        assert_eq!(
            list.len(),
            3,
            "Expected migration to pick up all 3 legacy threads even when \
             ThreadStore::reload has not yet completed, but got {} entries",
            list.len()
        );
    }

    #[gpui::test]
    async fn test_draft_thread_metadata_promotes_on_first_message(cx: &mut TestAppContext) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        let project = Project::test(fs, None::<&Path>, cx).await;
        let connection = StubAgentConnection::new();

        let (panel, mut vcx) = setup_panel_with_project(project, cx);
        crate::test_support::open_thread_with_connection(&panel, connection, &mut vcx);

        let thread = panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());
        let session_id = thread.read_with(&vcx, |t, _| t.session_id().clone());
        let thread_id = crate::test_support::active_thread_id(&panel, &vcx);

        // Empty drafts have cache metadata but no database row.
        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            assert!(store.entry(thread_id).is_some());
            assert!(
                store
                    .db
                    .list()
                    .unwrap()
                    .iter()
                    .all(|row| row.thread_id != thread_id)
            );
        });

        // A title alone does not make an empty draft persistent.
        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.set_title("Draft Thread".into(), cx).detach();
        });
        vcx.run_until_parked();

        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            assert!(store.entry(thread_id).is_some());
            assert!(
                store
                    .db
                    .list()
                    .unwrap()
                    .iter()
                    .all(|row| row.thread_id != thread_id)
            );
        });

        // Pushing content promotes the draft: session_id is now populated.
        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "Hello".into(), cx);
        });
        vcx.run_until_parked();

        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            assert_eq!(store.entry_ids().count(), 1);
            assert_eq!(
                store.entry(thread_id).unwrap().session_id.as_ref(),
                Some(&session_id),
            );
        });
    }

    #[gpui::test]
    async fn test_nonempty_thread_metadata_preserved_when_thread_released(cx: &mut TestAppContext) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        let project = Project::test(fs, None::<&Path>, cx).await;
        let connection = StubAgentConnection::new();

        let (panel, mut vcx) = setup_panel_with_project(project, cx);
        crate::test_support::open_thread_with_connection(&panel, connection, &mut vcx);

        let session_id = crate::test_support::active_session_id(&panel, &vcx);
        let thread = panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());

        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "Hello".into(), cx);
        });
        vcx.run_until_parked();

        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            assert_eq!(store.entry_ids().count(), 1);
            assert!(store.entry_by_session(&session_id).is_some());
        });

        // Dropping the panel releases the ConversationView and its thread.
        drop(panel);
        cx.update(|_| {});
        cx.run_until_parked();

        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            assert_eq!(store.entry_ids().count(), 1);
            assert!(store.entry_by_session(&session_id).is_some());
        });
    }

    #[gpui::test]
    async fn test_threads_without_project_association_are_archived_by_default(
        cx: &mut TestAppContext,
    ) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        let project_without_worktree = Project::test(fs.clone(), None::<&Path>, cx).await;
        let project_with_worktree = Project::test(fs, [Path::new("/project-a")], cx).await;

        // Thread in project without worktree
        let (panel_no_wt, mut vcx_no_wt) = setup_panel_with_project(project_without_worktree, cx);
        crate::test_support::open_thread_with_connection(
            &panel_no_wt,
            StubAgentConnection::new(),
            &mut vcx_no_wt,
        );
        let thread_no_wt = panel_no_wt.read_with(&vcx_no_wt, |panel, cx| {
            panel.active_agent_thread(cx).unwrap()
        });
        thread_no_wt.update_in(&mut vcx_no_wt, |thread, _window, cx| {
            thread.push_user_content_block(None, "content".into(), cx);
            thread.set_title("No Project Thread".into(), cx).detach();
        });
        vcx_no_wt.run_until_parked();
        let session_without_worktree =
            crate::test_support::active_session_id(&panel_no_wt, &vcx_no_wt);

        // Thread in project with worktree
        let (panel_wt, mut vcx_wt) = setup_panel_with_project(project_with_worktree, cx);
        crate::test_support::open_thread_with_connection(
            &panel_wt,
            StubAgentConnection::new(),
            &mut vcx_wt,
        );
        let thread_wt =
            panel_wt.read_with(&vcx_wt, |panel, cx| panel.active_agent_thread(cx).unwrap());
        thread_wt.update_in(&mut vcx_wt, |thread, _window, cx| {
            thread.push_user_content_block(None, "content".into(), cx);
            thread.set_title("Project Thread".into(), cx).detach();
        });
        vcx_wt.run_until_parked();
        let session_with_worktree = crate::test_support::active_session_id(&panel_wt, &vcx_wt);

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let without_worktree = store
                .entry_by_session(&session_without_worktree)
                .expect("missing metadata for thread without project association");
            assert!(without_worktree.folder_paths().is_empty());
            assert!(
                without_worktree.archived,
                "expected thread without project association to be archived"
            );

            let with_worktree = store
                .entry_by_session(&session_with_worktree)
                .expect("missing metadata for thread with project association");
            assert_eq!(
                *with_worktree.folder_paths(),
                PathList::new(&[Path::new("/project-a")])
            );
            assert!(
                !with_worktree.archived,
                "expected thread with project association to remain unarchived"
            );
        });
    }

    #[gpui::test]
    async fn test_subagent_threads_excluded_from_sidebar_metadata(cx: &mut TestAppContext) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        let project = Project::test(fs, None::<&Path>, cx).await;
        let connection = Rc::new(StubAgentConnection::new());

        // Create a regular (non-subagent) thread through the panel.
        let (panel, mut vcx) = setup_panel_with_project(project.clone(), cx);
        crate::test_support::open_thread_with_connection(&panel, (*connection).clone(), &mut vcx);

        let regular_thread =
            panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());
        let regular_session_id = regular_thread.read_with(&vcx, |t, _| t.session_id().clone());

        regular_thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "content".into(), cx);
            thread.set_title("Regular Thread".into(), cx).detach();
        });
        vcx.run_until_parked();

        // Create a standalone subagent AcpThread (not wrapped in a
        // ConversationView). The ThreadMetadataStore only observes
        // ConversationView events, so this thread's events should
        // have no effect on sidebar metadata.
        let subagent_session_id = acp::SessionId::new("subagent-session");
        let subagent_thread = cx.update(|cx| {
            let action_log = cx.new(|_| ActionLog::new(project.clone()));
            cx.new(|cx| {
                acp_thread::AcpThread::new(
                    Some(regular_session_id.clone()),
                    Some("Subagent Thread".into()),
                    None,
                    connection.clone(),
                    project.clone(),
                    action_log,
                    subagent_session_id.clone(),
                    watch::Receiver::constant(acp::PromptCapabilities::new()),
                    cx,
                )
            })
        });

        cx.update(|cx| {
            subagent_thread.update(cx, |thread, cx| {
                thread
                    .set_title("Subagent Thread Title".into(), cx)
                    .detach();
            });
        });
        cx.run_until_parked();

        // Only the regular thread should appear in sidebar metadata.
        // The subagent thread is excluded because the metadata store
        // only observes ConversationView events.
        let list = cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.read(cx).entries().cloned().collect::<Vec<_>>()
        });

        assert_eq!(
            list.len(),
            1,
            "Expected only the regular thread in sidebar metadata, \
             but found {} entries (subagent threads are leaking into the sidebar)",
            list.len(),
        );
        assert_eq!(list[0].session_id.as_ref().unwrap(), &regular_session_id);
        assert_eq!(list[0].display_title(), "Regular Thread");
    }

    #[gpui::test]
    async fn test_archive_and_unarchive_thread(cx: &mut TestAppContext) {
        init_test(cx);

        let paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();
        let metadata = make_metadata("session-1", "Thread 1", now, paths.clone());
        let thread_id = metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let path_entries: Vec<_> = store
                .entries_for_path(&paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(path_entries, vec!["session-1"]);

            assert_eq!(store.archived_entries().count(), 0);
        });

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.archive(thread_id, None, cx);
            });
        });

        // Thread 1 should now be archived
        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let path_entries: Vec<_> = store
                .entries_for_path(&paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert!(path_entries.is_empty());

            let archived: Vec<_> = store.archived_entries().collect();
            assert_eq!(archived.len(), 1);
            assert_eq!(
                archived[0].session_id.as_ref().unwrap().0.as_ref(),
                "session-1"
            );
            assert!(archived[0].archived);
        });

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.unarchive(thread_id, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let path_entries: Vec<_> = store
                .entries_for_path(&paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(path_entries, vec!["session-1"]);

            assert_eq!(store.archived_entries().count(), 0);
        });
    }

    #[gpui::test]
    async fn test_entries_for_path_excludes_archived(cx: &mut TestAppContext) {
        init_test(cx);

        let paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();

        let metadata1 = make_metadata("session-1", "Active Thread", now, paths.clone());
        let metadata2 = make_metadata(
            "session-2",
            "Archived Thread",
            now - chrono::Duration::seconds(1),
            paths.clone(),
        );
        let session2_thread_id = metadata2.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata1, cx);
                store.save(metadata2, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.archive(session2_thread_id, None, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let path_entries: Vec<_> = store
                .entries_for_path(&paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(path_entries, vec!["session-1"]);

            assert_eq!(store.entries().count(), 2);

            let archived: Vec<_> = store
                .archived_entries()
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(archived, vec!["session-2"]);
        });
    }

    #[gpui::test]
    async fn test_entries_filter_by_remote_connection(cx: &mut TestAppContext) {
        init_test(cx);

        let main_paths = PathList::new(&[Path::new("/project-a")]);
        let linked_paths = PathList::new(&[Path::new("/wt-feature")]);
        let now = Utc::now();

        let remote_a = RemoteConnectionOptions::Mock(remote::MockConnectionOptions { id: 1 });
        let remote_b = RemoteConnectionOptions::Mock(remote::MockConnectionOptions { id: 2 });

        // Three threads at the same folder_paths but different hosts.
        let local_thread = make_metadata("local-session", "Local Thread", now, main_paths.clone());

        let mut remote_a_thread = make_metadata(
            "remote-a-session",
            "Remote A Thread",
            now - chrono::Duration::seconds(1),
            main_paths.clone(),
        );
        remote_a_thread.remote_connection = Some(remote_a.clone());

        let mut remote_b_thread = make_metadata(
            "remote-b-session",
            "Remote B Thread",
            now - chrono::Duration::seconds(2),
            main_paths.clone(),
        );
        remote_b_thread.remote_connection = Some(remote_b.clone());

        let linked_worktree_paths =
            WorktreePaths::from_path_lists(main_paths.clone(), linked_paths).unwrap();

        let local_linked_thread = ThreadMetadata {
            thread_id: ThreadId::new(),
            archived: false,
            session_id: Some(acp::SessionId::new("local-linked")),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: Some("Local Linked".into()),
            title_override: None,
            updated_at: now,
            created_at: Some(now),
            interacted_at: None,
            worktree_paths: linked_worktree_paths.clone(),
            remote_connection: None,
        };

        let remote_linked_thread = ThreadMetadata {
            thread_id: ThreadId::new(),
            archived: false,
            session_id: Some(acp::SessionId::new("remote-linked")),
            agent_id: agent::ZED_AGENT_ID.clone(),
            title: Some("Remote Linked".into()),
            title_override: None,
            updated_at: now - chrono::Duration::seconds(1),
            created_at: Some(now - chrono::Duration::seconds(1)),
            interacted_at: None,
            worktree_paths: linked_worktree_paths,
            remote_connection: Some(remote_a.clone()),
        };

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(local_thread, cx);
                store.save(remote_a_thread, cx);
                store.save(remote_b_thread, cx);
                store.save(local_linked_thread, cx);
                store.save(remote_linked_thread, cx);
            });
        });
        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let local_entries: Vec<_> = store
                .entries_for_path(&main_paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(local_entries, vec!["local-session"]);

            let remote_a_entries: Vec<_> = store
                .entries_for_path(&main_paths, Some(&remote_a))
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(remote_a_entries, vec!["remote-a-session"]);

            let remote_b_entries: Vec<_> = store
                .entries_for_path(&main_paths, Some(&remote_b))
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(remote_b_entries, vec!["remote-b-session"]);

            let mut local_main_entries: Vec<_> = store
                .entries_for_main_worktree_path(&main_paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            local_main_entries.sort();
            assert_eq!(local_main_entries, vec!["local-linked", "local-session"]);

            let mut remote_main_entries: Vec<_> = store
                .entries_for_main_worktree_path(&main_paths, Some(&remote_a))
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            remote_main_entries.sort();
            assert_eq!(
                remote_main_entries,
                vec!["remote-a-session", "remote-linked"]
            );
        });
    }

    #[gpui::test]
    async fn test_save_all_persists_multiple_threads(cx: &mut TestAppContext) {
        init_test(cx);

        let paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();

        let m1 = make_metadata("session-1", "Thread One", now, paths.clone());
        let m2 = make_metadata(
            "session-2",
            "Thread Two",
            now - chrono::Duration::seconds(1),
            paths.clone(),
        );
        let m3 = make_metadata(
            "session-3",
            "Thread Three",
            now - chrono::Duration::seconds(2),
            paths,
        );

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save_all(vec![m1, m2, m3], cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            assert_eq!(store.entries().count(), 3);
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-1"))
                    .is_some()
            );
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-2"))
                    .is_some()
            );
            assert!(
                store
                    .entry_by_session(&acp::SessionId::new("session-3"))
                    .is_some()
            );

            assert_eq!(store.entry_ids().count(), 3);
        });
    }

    #[gpui::test]
    async fn test_archived_flag_persists_across_reload(cx: &mut TestAppContext) {
        init_test(cx);

        let paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();
        let metadata = make_metadata("session-1", "Thread 1", now, paths.clone());
        let thread_id = metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.archive(thread_id, None, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                let _ = store.reload(cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let thread = store
                .entry_by_session(&acp::SessionId::new("session-1"))
                .expect("thread should exist after reload");
            assert!(thread.archived);

            let path_entries: Vec<_> = store
                .entries_for_path(&paths, None)
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert!(path_entries.is_empty());

            let archived: Vec<_> = store
                .archived_entries()
                .filter_map(|e| e.session_id.as_ref().map(|s| s.0.to_string()))
                .collect();
            assert_eq!(archived, vec!["session-1"]);
        });
    }

    #[gpui::test]
    async fn test_archive_nonexistent_thread_is_noop(cx: &mut TestAppContext) {
        init_test(cx);

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.archive(ThreadId::new(), None, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            assert!(store.is_empty());
            assert_eq!(store.entries().count(), 0);
            assert_eq!(store.archived_entries().count(), 0);
        });
    }

    #[gpui::test]
    async fn test_save_followed_by_archiving_without_parking(cx: &mut TestAppContext) {
        init_test(cx);

        let paths = PathList::new(&[Path::new("/project-a")]);
        let now = Utc::now();
        let metadata = make_metadata("session-1", "Thread 1", now, paths);
        let thread_id = metadata.thread_id;

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.save(metadata.clone(), cx);
                store.archive(thread_id, None, cx);
            });
        });

        cx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);

            let entries: Vec<ThreadMetadata> = store.entries().cloned().collect();
            pretty_assertions::assert_eq!(
                entries,
                vec![ThreadMetadata {
                    archived: true,
                    ..metadata
                }]
            );
        });
    }

    #[gpui::test]
    async fn test_create_and_retrieve_archived_worktree(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let id = store
            .read_with(cx, |store, cx| {
                store.create_archived_worktree(
                    "/tmp/worktree".to_string(),
                    "/home/user/repo".to_string(),
                    Some("feature-branch".to_string()),
                    "staged_aaa".to_string(),
                    "unstaged_bbb".to_string(),
                    "original_000".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();

        let thread_id_1 = ThreadId::new();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_1, id, cx)
            })
            .await
            .unwrap();

        let worktrees = store
            .read_with(cx, |store, cx| {
                store.get_archived_worktrees_for_thread(thread_id_1, cx)
            })
            .await
            .unwrap();

        assert_eq!(worktrees.len(), 1);
        let wt = &worktrees[0];
        assert_eq!(wt.id, id);
        assert_eq!(wt.worktree_path, PathBuf::from("/tmp/worktree"));
        assert_eq!(wt.main_repo_path, PathBuf::from("/home/user/repo"));
        assert_eq!(wt.branch_name.as_deref(), Some("feature-branch"));
        assert_eq!(wt.staged_commit_hash, "staged_aaa");
        assert_eq!(wt.unstaged_commit_hash, "unstaged_bbb");
        assert_eq!(wt.original_commit_hash, "original_000");
    }

    #[gpui::test]
    async fn test_delete_archived_worktree(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let id = store
            .read_with(cx, |store, cx| {
                store.create_archived_worktree(
                    "/tmp/worktree".to_string(),
                    "/home/user/repo".to_string(),
                    Some("main".to_string()),
                    "deadbeef".to_string(),
                    "deadbeef".to_string(),
                    "original_000".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();

        let thread_id_1 = ThreadId::new();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_1, id, cx)
            })
            .await
            .unwrap();

        store
            .read_with(cx, |store, cx| store.delete_archived_worktree(id, cx))
            .await
            .unwrap();

        let worktrees = store
            .read_with(cx, |store, cx| {
                store.get_archived_worktrees_for_thread(thread_id_1, cx)
            })
            .await
            .unwrap();
        assert!(worktrees.is_empty());
    }

    #[gpui::test]
    async fn test_link_multiple_threads_to_archived_worktree(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let id = store
            .read_with(cx, |store, cx| {
                store.create_archived_worktree(
                    "/tmp/worktree".to_string(),
                    "/home/user/repo".to_string(),
                    None,
                    "abc123".to_string(),
                    "abc123".to_string(),
                    "original_000".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();

        let thread_id_1 = ThreadId::new();
        let thread_id_2 = ThreadId::new();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_1, id, cx)
            })
            .await
            .unwrap();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_2, id, cx)
            })
            .await
            .unwrap();

        let wt1 = store
            .read_with(cx, |store, cx| {
                store.get_archived_worktrees_for_thread(thread_id_1, cx)
            })
            .await
            .unwrap();

        let wt2 = store
            .read_with(cx, |store, cx| {
                store.get_archived_worktrees_for_thread(thread_id_2, cx)
            })
            .await
            .unwrap();

        assert_eq!(wt1.len(), 1);
        assert_eq!(wt2.len(), 1);
        assert_eq!(wt1[0].id, wt2[0].id);
    }

    #[gpui::test]
    async fn test_complete_worktree_restore_multiple_paths(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let original_paths = PathList::new(&[
            Path::new("/projects/worktree-a"),
            Path::new("/projects/worktree-b"),
            Path::new("/other/unrelated"),
        ]);
        let meta = make_metadata("session-multi", "Multi Thread", Utc::now(), original_paths);
        let thread_id = meta.thread_id;

        store.update(cx, |store, cx| {
            store.save(meta, cx);
        });

        let replacements = vec![
            (
                PathBuf::from("/projects/worktree-a"),
                PathBuf::from("/restored/worktree-a"),
            ),
            (
                PathBuf::from("/projects/worktree-b"),
                PathBuf::from("/restored/worktree-b"),
            ),
        ];

        store.update(cx, |store, cx| {
            store.complete_worktree_restore(thread_id, &replacements, cx);
        });

        let entry = store.read_with(cx, |store, _cx| store.entry(thread_id).cloned());
        let entry = entry.unwrap();
        let paths = entry.folder_paths().paths();
        assert_eq!(paths.len(), 3);
        assert!(paths.contains(&PathBuf::from("/restored/worktree-a")));
        assert!(paths.contains(&PathBuf::from("/restored/worktree-b")));
        assert!(paths.contains(&PathBuf::from("/other/unrelated")));
    }

    #[gpui::test]
    async fn test_complete_worktree_restore_preserves_unmatched_paths(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let original_paths =
            PathList::new(&[Path::new("/projects/worktree-a"), Path::new("/other/path")]);
        let meta = make_metadata("session-partial", "Partial", Utc::now(), original_paths);
        let thread_id = meta.thread_id;

        store.update(cx, |store, cx| {
            store.save(meta, cx);
        });

        let replacements = vec![
            (
                PathBuf::from("/projects/worktree-a"),
                PathBuf::from("/new/worktree-a"),
            ),
            (
                PathBuf::from("/nonexistent/path"),
                PathBuf::from("/should/not/appear"),
            ),
        ];

        store.update(cx, |store, cx| {
            store.complete_worktree_restore(thread_id, &replacements, cx);
        });

        let entry = store.read_with(cx, |store, _cx| store.entry(thread_id).cloned());
        let entry = entry.unwrap();
        let paths = entry.folder_paths().paths();
        assert_eq!(paths.len(), 2);
        assert!(paths.contains(&PathBuf::from("/new/worktree-a")));
        assert!(paths.contains(&PathBuf::from("/other/path")));
        assert!(!paths.contains(&PathBuf::from("/should/not/appear")));
    }

    #[gpui::test]
    async fn test_update_restored_worktree_paths_multiple(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let original_paths = PathList::new(&[
            Path::new("/projects/worktree-a"),
            Path::new("/projects/worktree-b"),
            Path::new("/other/unrelated"),
        ]);
        let meta = make_metadata("session-multi", "Multi Thread", Utc::now(), original_paths);
        let thread_id = meta.thread_id;

        store.update(cx, |store, cx| {
            store.save(meta, cx);
        });

        let replacements = vec![
            (
                PathBuf::from("/projects/worktree-a"),
                PathBuf::from("/restored/worktree-a"),
            ),
            (
                PathBuf::from("/projects/worktree-b"),
                PathBuf::from("/restored/worktree-b"),
            ),
        ];

        store.update(cx, |store, cx| {
            store.update_restored_worktree_paths(thread_id, &replacements, cx);
        });

        let entry = store.read_with(cx, |store, _cx| store.entry(thread_id).cloned());
        let entry = entry.unwrap();
        let paths = entry.folder_paths().paths();
        assert_eq!(paths.len(), 3);
        assert!(paths.contains(&PathBuf::from("/restored/worktree-a")));
        assert!(paths.contains(&PathBuf::from("/restored/worktree-b")));
        assert!(paths.contains(&PathBuf::from("/other/unrelated")));
    }

    #[gpui::test]
    async fn test_update_restored_worktree_paths_preserves_unmatched(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let original_paths =
            PathList::new(&[Path::new("/projects/worktree-a"), Path::new("/other/path")]);
        let meta = make_metadata("session-partial", "Partial", Utc::now(), original_paths);
        let thread_id = meta.thread_id;

        store.update(cx, |store, cx| {
            store.save(meta, cx);
        });

        let replacements = vec![
            (
                PathBuf::from("/projects/worktree-a"),
                PathBuf::from("/new/worktree-a"),
            ),
            (
                PathBuf::from("/nonexistent/path"),
                PathBuf::from("/should/not/appear"),
            ),
        ];

        store.update(cx, |store, cx| {
            store.update_restored_worktree_paths(thread_id, &replacements, cx);
        });

        let entry = store.read_with(cx, |store, _cx| store.entry(thread_id).cloned());
        let entry = entry.unwrap();
        let paths = entry.folder_paths().paths();
        assert_eq!(paths.len(), 2);
        assert!(paths.contains(&PathBuf::from("/new/worktree-a")));
        assert!(paths.contains(&PathBuf::from("/other/path")));
        assert!(!paths.contains(&PathBuf::from("/should/not/appear")));
    }

    #[test]
    fn test_list_reads_database_saved_before_delta_clones() {
        let connection = db::sqlez::connection::Connection::open_memory(Some(
            "test_list_reads_database_saved_before_delta_clones",
        ));
        connection
            .migrate(
                ThreadMetadataDb::NAME,
                &ThreadMetadataDb::MIGRATIONS[..ThreadMetadataDb::MIGRATIONS.len() - 1],
                &mut |_, _, _| false,
            )
            .unwrap();
        let thread_id = ThreadId(uuid::Uuid::new_v4());
        let old_id = ThreadId(uuid::Uuid::new_v4());
        connection
            .exec_bound::<(uuid::Uuid, &str, &str, &str)>(
                "INSERT INTO sidebar_threads (thread_id, session_id, title, updated_at) \
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .unwrap()((
            thread_id.0,
            "session",
            "Saved by an older build",
            "2024-01-01T00:00:00Z",
        ))
        .unwrap();
        connection
            .exec_bound::<(ThreadId, ThreadId)>(
                "INSERT INTO sidebar_thread_aliases (old_thread_id, canonical_thread_id) VALUES (?1, ?2)",
            )
            .unwrap()((old_id, thread_id))
            .unwrap();

        let titles = list_thread_metadata_from_connection(&connection)
            .unwrap()
            .into_iter()
            .map(|thread| thread.title())
            .collect::<Vec<_>>();

        assert_eq!(titles, [Some("Saved by an older build".into())]);

        connection
            .migrate(
                ThreadMetadataDb::NAME,
                ThreadMetadataDb::MIGRATIONS,
                &mut |_, _, _| false,
            )
            .unwrap();
        assert_eq!(
            ThreadMetadataDb::alias_on_connection(&connection, old_id).unwrap(),
            Some(thread_id),
        );
        let upgraded = list_thread_metadata_from_connection(&connection).unwrap();
        assert_eq!(upgraded.len(), 1);
        assert_eq!(upgraded[0].thread_id, thread_id);
        assert_eq!(upgraded[0].title(), Some("Saved by an older build".into()));
    }

    #[gpui::test]
    async fn test_change_worktree_paths_skips_unchanged_threads(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));
        let folder_paths = PathList::new(&[Path::new("/projects/checkout")]);
        let metadata = make_metadata("session", "Thread", Utc::now(), folder_paths.clone());
        let thread_id = metadata.thread_id;
        store.update(cx, |store, cx| {
            store.save(metadata, cx);
        });
        cx.run_until_parked();

        let notification_count = Rc::new(std::cell::Cell::new(0));
        let _subscription = cx.update(|cx| {
            let notification_count = notification_count.clone();
            cx.observe(&store, move |_, _| {
                notification_count.set(notification_count.get() + 1);
            })
        });
        let mut main_paths = Vec::new();
        for _ in 0..2 {
            store.update(cx, |store, cx| {
                store.change_worktree_paths(
                    &folder_paths,
                    None,
                    |paths| {
                        paths.add_path(
                            Path::new("/projects/source"),
                            Path::new("/projects/checkout"),
                        )
                    },
                    cx,
                );
            });
            cx.run_until_parked();
            main_paths.push(store.read_with(cx, |store, _| {
                store
                    .entry(thread_id)
                    .map(|thread| thread.main_worktree_paths().paths().to_vec())
            }));
        }

        assert_eq!(
            (main_paths, notification_count.get()),
            (vec![Some(vec![PathBuf::from("/projects/source")]); 2], 1)
        );
    }

    #[gpui::test]
    async fn test_multiple_archived_worktrees_per_thread(cx: &mut TestAppContext) {
        init_test(cx);
        let store = cx.update(|cx| ThreadMetadataStore::global(cx));

        let id1 = store
            .read_with(cx, |store, cx| {
                store.create_archived_worktree(
                    "/projects/worktree-a".to_string(),
                    "/home/user/repo".to_string(),
                    Some("branch-a".to_string()),
                    "staged_a".to_string(),
                    "unstaged_a".to_string(),
                    "original_000".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();

        let id2 = store
            .read_with(cx, |store, cx| {
                store.create_archived_worktree(
                    "/projects/worktree-b".to_string(),
                    "/home/user/repo".to_string(),
                    Some("branch-b".to_string()),
                    "staged_b".to_string(),
                    "unstaged_b".to_string(),
                    "original_000".to_string(),
                    cx,
                )
            })
            .await
            .unwrap();

        let thread_id_1 = ThreadId::new();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_1, id1, cx)
            })
            .await
            .unwrap();

        store
            .read_with(cx, |store, cx| {
                store.link_thread_to_archived_worktree(thread_id_1, id2, cx)
            })
            .await
            .unwrap();

        let worktrees = store
            .read_with(cx, |store, cx| {
                store.get_archived_worktrees_for_thread(thread_id_1, cx)
            })
            .await
            .unwrap();

        assert_eq!(worktrees.len(), 2);

        let paths: Vec<&Path> = worktrees
            .iter()
            .map(|w| w.worktree_path.as_path())
            .collect();
        assert!(paths.contains(&Path::new("/projects/worktree-a")));
        assert!(paths.contains(&Path::new("/projects/worktree-b")));
    }

    // ── Migration tests ────────────────────────────────────────────────

    #[test]
    fn test_thread_id_primary_key_migration_backfills_null_thread_ids() {
        use db::sqlez::connection::Connection;

        let connection =
            Connection::open_memory(Some("test_thread_id_pk_migration_backfills_nulls"));

        // Run migrations 0-6 (the old schema, before the thread_id PK migration).
        let old_migrations: &[&str] = &ThreadMetadataDb::MIGRATIONS[..7];
        connection
            .migrate(ThreadMetadataDb::NAME, old_migrations, &mut |_, _, _| false)
            .expect("old migrations should succeed");

        // Insert rows: one with a thread_id, two without.
        connection
            .exec(
                "INSERT INTO sidebar_threads \
                 (session_id, title, updated_at, thread_id) \
                 VALUES ('has-tid', 'Has ThreadId', '2025-01-01T00:00:00Z', X'0102030405060708090A0B0C0D0E0F10')",
            )
            .unwrap()()
            .unwrap();
        connection
            .exec(
                "INSERT INTO sidebar_threads \
                 (session_id, title, updated_at) \
                 VALUES ('no-tid-1', 'No ThreadId 1', '2025-01-02T00:00:00Z')",
            )
            .unwrap()()
        .unwrap();
        connection
            .exec(
                "INSERT INTO sidebar_threads \
                 (session_id, title, updated_at) \
                 VALUES ('no-tid-2', 'No ThreadId 2', '2025-01-03T00:00:00Z')",
            )
            .unwrap()()
        .unwrap();

        // Set up archived_git_worktrees + thread_archived_worktrees rows
        // referencing the session without a thread_id.
        connection
            .exec(
                "INSERT INTO archived_git_worktrees \
                 (id, worktree_path, main_repo_path, staged_commit_hash, unstaged_commit_hash, original_commit_hash) \
                 VALUES (1, '/wt', '/main', 'abc', 'def', '000')",
            )
            .unwrap()()
            .unwrap();
        connection
            .exec(
                "INSERT INTO thread_archived_worktrees \
                 (session_id, archived_worktree_id) \
                 VALUES ('no-tid-1', 1)",
            )
            .unwrap()()
        .unwrap();

        // Run all current migrations. sqlez skips the already-applied ones and
        // runs the remaining migrations.
        run_thread_metadata_migrations(&connection);

        // All 3 rows should survive with non-NULL thread_ids.
        let count: i64 = connection
            .select_row_bound::<(), i64>("SELECT COUNT(*) FROM sidebar_threads")
            .unwrap()(())
        .unwrap()
        .unwrap();
        assert_eq!(count, 3, "all 3 rows should survive the migration");

        let null_count: i64 = connection
            .select_row_bound::<(), i64>(
                "SELECT COUNT(*) FROM sidebar_threads WHERE thread_id IS NULL",
            )
            .unwrap()(())
        .unwrap()
        .unwrap();
        assert_eq!(
            null_count, 0,
            "no rows should have NULL thread_id after migration"
        );

        // The row that already had a thread_id should keep its original value.
        let original_tid: Vec<u8> = connection
            .select_row_bound::<&str, Vec<u8>>(
                "SELECT thread_id FROM sidebar_threads WHERE session_id = ?",
            )
            .unwrap()("has-tid")
        .unwrap()
        .unwrap();
        assert_eq!(
            original_tid,
            vec![
                0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
                0x0F, 0x10
            ],
            "pre-existing thread_id should be preserved"
        );

        // The two rows that had NULL thread_ids should now have distinct non-empty blobs.
        let generated_tid_1: Vec<u8> = connection
            .select_row_bound::<&str, Vec<u8>>(
                "SELECT thread_id FROM sidebar_threads WHERE session_id = ?",
            )
            .unwrap()("no-tid-1")
        .unwrap()
        .unwrap();
        let generated_tid_2: Vec<u8> = connection
            .select_row_bound::<&str, Vec<u8>>(
                "SELECT thread_id FROM sidebar_threads WHERE session_id = ?",
            )
            .unwrap()("no-tid-2")
        .unwrap()
        .unwrap();
        assert_eq!(
            generated_tid_1.len(),
            16,
            "generated thread_id should be 16 bytes"
        );
        assert_eq!(
            generated_tid_2.len(),
            16,
            "generated thread_id should be 16 bytes"
        );
        assert_ne!(
            generated_tid_1, generated_tid_2,
            "each generated thread_id should be unique"
        );

        // The thread_archived_worktrees join row should have migrated
        // using the backfilled thread_id from the session without a
        // pre-existing thread_id.
        let archived_count: i64 = connection
            .select_row_bound::<(), i64>("SELECT COUNT(*) FROM thread_archived_worktrees")
            .unwrap()(())
        .unwrap()
        .unwrap();
        assert_eq!(
            archived_count, 1,
            "thread_archived_worktrees row should survive migration"
        );

        // The thread_archived_worktrees row should reference the
        // backfilled thread_id of the 'no-tid-1' session.
        let archived_tid: Vec<u8> = connection
            .select_row_bound::<(), Vec<u8>>(
                "SELECT thread_id FROM thread_archived_worktrees LIMIT 1",
            )
            .unwrap()(())
        .unwrap()
        .unwrap();
        assert_eq!(
            archived_tid, generated_tid_1,
            "thread_archived_worktrees should reference the backfilled thread_id"
        );
    }

    // ── ThreadWorktreePaths tests ──────────────────────────────────────

    /// Helper to build a `ThreadWorktreePaths` from (main, folder) pairs.
    fn make_worktree_paths(pairs: &[(&str, &str)]) -> WorktreePaths {
        let (mains, folders): (Vec<&Path>, Vec<&Path>) = pairs
            .iter()
            .map(|(m, f)| (Path::new(*m), Path::new(*f)))
            .unzip();
        WorktreePaths::from_path_lists(PathList::new(&mains), PathList::new(&folders)).unwrap()
    }

    #[test]
    fn test_thread_worktree_paths_full_add_then_remove_cycle() {
        // Full scenario from the issue:
        //   1. Start with linked worktree selectric → zed
        //   2. Add cloud
        //   3. Remove zed

        let mut paths = make_worktree_paths(&[("/projects/zed", "/worktrees/selectric/zed")]);

        // Step 2: add cloud
        paths.add_path(Path::new("/projects/cloud"), Path::new("/projects/cloud"));

        assert_eq!(paths.ordered_pairs().count(), 2);
        assert_eq!(
            paths.folder_path_list(),
            &PathList::new(&[
                Path::new("/worktrees/selectric/zed"),
                Path::new("/projects/cloud"),
            ])
        );
        assert_eq!(
            paths.main_worktree_path_list(),
            &PathList::new(&[Path::new("/projects/zed"), Path::new("/projects/cloud"),])
        );

        // Step 3: remove zed
        paths.remove_main_path(Path::new("/projects/zed"));

        assert_eq!(paths.ordered_pairs().count(), 1);
        assert_eq!(
            paths.folder_path_list(),
            &PathList::new(&[Path::new("/projects/cloud")])
        );
        assert_eq!(
            paths.main_worktree_path_list(),
            &PathList::new(&[Path::new("/projects/cloud")])
        );
    }

    #[test]
    fn test_thread_worktree_paths_add_is_idempotent() {
        let mut paths = make_worktree_paths(&[("/projects/zed", "/projects/zed")]);

        paths.add_path(Path::new("/projects/zed"), Path::new("/projects/zed"));

        assert_eq!(paths.ordered_pairs().count(), 1);
    }

    #[test]
    fn test_thread_worktree_paths_add_replaces_main_path_of_existing_folder() {
        let mut paths = make_worktree_paths(&[
            ("/projects/zed", "/worktrees/selectric/zed"),
            ("/projects/cloud", "/projects/cloud"),
        ]);

        paths.add_path(
            Path::new("/projects/zed-renamed"),
            Path::new("/worktrees/selectric/zed"),
        );

        assert_eq!(
            paths
                .ordered_pairs()
                .map(|(main_path, folder_path)| (main_path.as_path(), folder_path.as_path()))
                .collect::<Vec<_>>(),
            [
                (
                    Path::new("/projects/zed-renamed"),
                    Path::new("/worktrees/selectric/zed")
                ),
                (Path::new("/projects/cloud"), Path::new("/projects/cloud")),
            ]
        );
    }

    #[test]
    fn test_thread_worktree_paths_remove_nonexistent_is_noop() {
        let mut paths = make_worktree_paths(&[("/projects/zed", "/worktrees/selectric/zed")]);

        paths.remove_main_path(Path::new("/projects/nonexistent"));

        assert_eq!(paths.ordered_pairs().count(), 1);
    }

    #[test]
    fn test_thread_worktree_paths_from_path_lists_preserves_association() {
        let folder = PathList::new(&[
            Path::new("/worktrees/selectric/zed"),
            Path::new("/projects/cloud"),
        ]);
        let main = PathList::new(&[Path::new("/projects/zed"), Path::new("/projects/cloud")]);

        let paths = WorktreePaths::from_path_lists(main, folder).unwrap();

        let pairs: Vec<_> = paths
            .ordered_pairs()
            .map(|(m, f)| (m.clone(), f.clone()))
            .collect();
        assert_eq!(pairs.len(), 2);
        assert!(pairs.contains(&(
            PathBuf::from("/projects/zed"),
            PathBuf::from("/worktrees/selectric/zed")
        )));
        assert!(pairs.contains(&(
            PathBuf::from("/projects/cloud"),
            PathBuf::from("/projects/cloud")
        )));
    }

    #[test]
    fn test_thread_worktree_paths_main_deduplicates_linked_worktrees() {
        // Two linked worktrees of the same main repo: the main_worktree_path_list
        // deduplicates because PathList stores unique sorted paths, but
        // ordered_pairs still has both entries.
        let paths = make_worktree_paths(&[
            ("/projects/zed", "/worktrees/selectric/zed"),
            ("/projects/zed", "/worktrees/feature/zed"),
        ]);

        // main_worktree_path_list has the duplicate main path twice
        // (PathList keeps all entries from its input)
        assert_eq!(paths.ordered_pairs().count(), 2);
        assert_eq!(
            paths.folder_path_list(),
            &PathList::new(&[
                Path::new("/worktrees/selectric/zed"),
                Path::new("/worktrees/feature/zed"),
            ])
        );
        assert_eq!(
            paths.main_worktree_path_list(),
            &PathList::new(&[Path::new("/projects/zed"), Path::new("/projects/zed"),])
        );
    }

    #[test]
    fn test_thread_worktree_paths_mismatched_lengths_returns_error() {
        let folder = PathList::new(&[
            Path::new("/worktrees/selectric/zed"),
            Path::new("/projects/cloud"),
        ]);
        let main = PathList::new(&[Path::new("/projects/zed")]);

        let result = WorktreePaths::from_path_lists(main, folder);
        assert!(result.is_err());
    }

    /// Regression test: archiving a thread created in a git worktree must
    /// preserve the thread's folder paths so that restoring it later does
    /// not prompt the user to re-associate a project.
    #[gpui::test]
    async fn test_archived_thread_retains_paths_after_worktree_removal(cx: &mut TestAppContext) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        fs.insert_tree(
            "/worktrees/feature",
            serde_json::json!({ "src": { "main.rs": "" } }),
        )
        .await;
        let project = Project::test(fs, [Path::new("/worktrees/feature")], cx).await;
        let connection = StubAgentConnection::new();

        let (panel, mut vcx) = setup_panel_with_project(project.clone(), cx);
        crate::test_support::open_thread_with_connection(&panel, connection, &mut vcx);

        let thread = panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());
        let thread_id = crate::test_support::active_thread_id(&panel, &vcx);

        // Push content so the event handler saves metadata with the
        // project's worktree paths.
        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "Hello".into(), cx);
        });
        vcx.run_until_parked();

        // Verify paths were saved correctly.
        let (folder_paths_before, main_paths_before) = cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            let entry = store.entry(thread_id).unwrap();
            assert!(
                !entry.folder_paths().is_empty(),
                "thread should have folder paths before archiving"
            );
            (
                entry.folder_paths().clone(),
                entry.main_worktree_paths().clone(),
            )
        });

        // Archive the thread.
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| {
                store.archive(thread_id, None, cx);
            });
        });
        cx.run_until_parked();

        // Remove the worktree from the project, simulating what the
        // archive flow does for linked git worktrees.
        let worktree_id = cx.update(|cx| {
            project
                .read(cx)
                .visible_worktrees(cx)
                .next()
                .unwrap()
                .read(cx)
                .id()
        });
        project.update(cx, |project, cx| {
            project.remove_worktree(worktree_id, cx);
        });
        cx.run_until_parked();

        // Trigger a thread event after archiving + worktree removal.
        // In production this happens when an async title-generation task
        // completes after the thread was archived.
        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.set_title("Generated title".into(), cx).detach();
        });
        vcx.run_until_parked();

        // The archived thread must still have its original folder paths.
        cx.read(|cx| {
            let store = ThreadMetadataStore::global(cx).read(cx);
            let entry = store.entry(thread_id).unwrap();
            assert!(entry.archived, "thread should still be archived");
            assert_eq!(
                entry.display_title().as_ref(),
                "Generated title",
                "title should still be updated for archived threads"
            );
            assert_eq!(
                entry.folder_paths(),
                &folder_paths_before,
                "archived thread must retain its folder paths after worktree \
                 removal + subsequent thread event, otherwise restoring it \
                 will prompt the user to re-associate a project"
            );
            assert_eq!(
                entry.main_worktree_paths(),
                &main_paths_before,
                "archived thread must retain its main worktree paths after \
                 worktree removal + subsequent thread event"
            );
        });
    }

    #[gpui::test]
    async fn test_collab_guest_threads_not_saved_to_metadata_store(cx: &mut TestAppContext) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        let project = Project::test(fs, [Path::new("/project-a")], cx).await;

        let (panel, mut vcx) = setup_panel_with_project(project.clone(), cx);
        crate::test_support::open_thread_with_connection(
            &panel,
            StubAgentConnection::new(),
            &mut vcx,
        );
        let thread = panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());
        let thread_id = crate::test_support::active_thread_id(&panel, &vcx);
        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "hello".into(), cx);
            thread.set_title("Thread".into(), cx).detach();
        });
        vcx.run_until_parked();

        // Confirm the thread is in the store while the project is local.
        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            assert!(
                store.read(cx).entry(thread_id).is_some(),
                "thread must be in the store while the project is local"
            );
        });

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            store.update(cx, |store, cx| {
                store.delete(thread_id, cx);
            });
        });
        project.update(cx, |project, _cx| {
            project.mark_as_collab_for_testing();
        });

        thread.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "more content".into(), cx);
        });
        vcx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            assert!(
                store.read(cx).entry(thread_id).is_none(),
                "threads must not be persisted while the project is a collab guest session"
            );
        });
    }

    // When a worktree is added to a collab project, update_thread_work_dirs
    // fires with the new worktree paths. Without an is_via_collab() guard it
    // overwrites the stored paths of any retained or active local threads with
    // the new (expanded) path set, corrupting metadata that belonged to the
    // guest's own local project.
    #[gpui::test]
    async fn test_collab_guest_retained_thread_paths_not_overwritten_on_worktree_change(
        cx: &mut TestAppContext,
    ) {
        init_test(cx);

        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/project-a", serde_json::json!({})).await;
        fs.insert_tree("/project-b", serde_json::json!({})).await;
        let project = Project::test(fs, [Path::new("/project-a")], cx).await;

        let (panel, mut vcx) = setup_panel_with_project(project.clone(), cx);

        // Open thread A and give it content so its metadata is saved with /project-a.
        crate::test_support::open_thread_with_connection(
            &panel,
            StubAgentConnection::new(),
            &mut vcx,
        );
        let thread_a_id = crate::test_support::active_thread_id(&panel, &vcx);
        let thread_a = panel.read_with(&vcx, |panel, cx| panel.active_agent_thread(cx).unwrap());
        thread_a.update_in(&mut vcx, |thread, _window, cx| {
            thread.push_user_content_block(None, "hello".into(), cx);
            thread.set_title("Thread A".into(), cx).detach();
        });
        vcx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let entry = store.read(cx).entry(thread_a_id).unwrap();
            assert_eq!(
                entry.folder_paths().paths(),
                &[std::path::PathBuf::from("/project-a")],
                "thread A must be saved with /project-a before collab"
            );
        });

        // Open thread B, making thread A a retained thread in the panel.
        crate::test_support::open_thread_with_connection(
            &panel,
            StubAgentConnection::new(),
            &mut vcx,
        );
        vcx.run_until_parked();

        // Transition the project into collab mode (simulates joining as a guest).
        project.update(cx, |project, _cx| {
            project.mark_as_collab_for_testing();
        });

        // Add a second worktree. For a real collab guest this would be one of
        // the host's worktrees arriving via the collab protocol, but here we
        // use a local path because the test infrastructure cannot easily produce
        // a remote worktree with a fully-scanned root entry.
        //
        // This fires WorktreeAdded → update_thread_work_dirs. Without an
        // is_via_collab() guard that call overwrites the stored paths of
        // retained thread A from {/project-a} to {/project-a, /project-b},
        // polluting its metadata with a path it never belonged to.
        project
            .update(cx, |project, cx| {
                project.find_or_create_worktree(Path::new("/project-b"), true, cx)
            })
            .await
            .unwrap();
        vcx.run_until_parked();

        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let entry = store
                .read(cx)
                .entry(thread_a_id)
                .expect("thread A must still exist in the store");
            assert_eq!(
                entry.folder_paths().paths(),
                &[std::path::PathBuf::from("/project-a")],
                "retained thread A's stored path must not be updated while the project is via collab"
            );
        });
    }
}
