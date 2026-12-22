//! Persistence belongs to the service so a cleared Zed database can recover the same groups.

use std::rc::{Rc, Weak};

use acp_thread::{AgentSessionList, GroupMoveDirection, SessionAttributes, SessionGroup};
use agent_client_protocol::v2::schema as acp;
use collections::{HashMap, HashSet};
use gpui::{App, AppContext as _, Context, Entity, Global, Task};
use remote::RemoteConnectionOptions;

use crate::{session_auto_import::SessionSource, thread_metadata_store::ThreadId};

struct GlobalSessionGroups(Entity<SessionGroups>);
impl Global for GlobalSessionGroups {}

#[derive(Clone, Hash, PartialEq, Eq)]
enum CatalogKey {
    Service(String),
    Project(String, String),
}

impl CatalogKey {
    fn new(service_id: &str, project_key: &str, service_wide: bool) -> Self {
        if service_wide {
            Self::Service(service_id.to_owned())
        } else {
            Self::Project(service_id.to_owned(), project_key.to_owned())
        }
    }

    fn service_id(&self) -> &str {
        match self {
            Self::Service(service_id) | Self::Project(service_id, _) => service_id,
        }
    }

    fn project_key(&self) -> &str {
        match self {
            Self::Service(_) => "",
            Self::Project(_, project_key) => project_key,
        }
    }
}

pub fn init(cx: &mut App) {
    let store = cx.new(|_| SessionGroups::default());
    cx.set_global(GlobalSessionGroups(store));
}

#[derive(Default)]
pub struct SessionGroups {
    connections: HashMap<SessionSource, Weak<dyn AgentSessionList>>,
    attributes: HashMap<(SessionSource, acp::SessionId), SessionAttributes>,
    catalogs: HashMap<CatalogKey, Vec<SessionGroup>>,
    pending: HashSet<CatalogKey>,
    dirty: HashSet<CatalogKey>,
    moving: HashSet<String>,
    pending_drafts: HashMap<ThreadId, (String, SessionAttributes)>,
    creating_drafts: HashMap<ThreadId, Weak<()>>,
}

impl SessionGroups {
    pub fn try_global(cx: &App) -> Option<Entity<Self>> {
        cx.try_global::<GlobalSessionGroups>()
            .map(|store| store.0.clone())
    }

    pub fn register(
        &mut self,
        source: SessionSource,
        list: &Rc<dyn AgentSessionList>,
        cx: &mut Context<Self>,
    ) {
        if list.supports_groups()
            && list.supports_session_attributes()
            && list.service_id().is_some()
        {
            if self
                .connections
                .get(&source)
                .is_some_and(|old| Weak::ptr_eq(old, &Rc::downgrade(list)))
            {
                return;
            }
            let projects = self
                .catalogs
                .keys()
                .filter(|key| Some(key.service_id()) == list.service_id())
                .map(|key| key.project_key().to_owned())
                .collect::<Vec<_>>();
            self.connections.insert(source, Rc::downgrade(list));
            if list.supports_service_groups() {
                self.refresh(list.clone(), String::new(), cx);
            }
            for project in projects {
                self.refresh(list.clone(), project, cx);
            }
            cx.notify();
        }
    }

    pub fn list_for_source(&self, source: &SessionSource) -> Option<Rc<dyn AgentSessionList>> {
        self.connections.get(source)?.upgrade()
    }

    pub fn live_list_for_source(&self, source: &SessionSource) -> Option<Rc<dyn AgentSessionList>> {
        self.list_for_source(source).filter(|list| list.is_alive())
    }

    pub fn list_for_service(&self, service_id: &str) -> Option<Rc<dyn AgentSessionList>> {
        self.list_for_service_with(service_id, |_| true)
    }

    fn list_for_service_with(
        &self,
        service_id: &str,
        predicate: impl Fn(&dyn AgentSessionList) -> bool,
    ) -> Option<Rc<dyn AgentSessionList>> {
        self.connections
            .values()
            .filter_map(Weak::upgrade)
            .filter(|list| {
                list.is_alive() && list.service_id() == Some(service_id) && predicate(list.as_ref())
            })
            .max_by_key(|list| list.supports_service_groups())
    }

    fn service_uses_global_groups(&self, service_id: &str) -> bool {
        self.list_for_service(service_id)
            .map(|list| list.supports_service_groups())
            .unwrap_or_else(|| {
                self.catalogs
                    .contains_key(&CatalogKey::Service(service_id.to_owned()))
            })
    }

    pub fn source_for_service(
        &self,
        service_id: &str,
        host: Option<&RemoteConnectionOptions>,
    ) -> Option<SessionSource> {
        self.connections
            .iter()
            .filter_map(|(source, list)| {
                let list = list.upgrade()?;
                (source.is_on_host(host)
                    && list.is_alive()
                    && list.service_id() == Some(service_id))
                .then(|| (source.clone(), list.supports_service_groups()))
            })
            .min_by(|(left, left_global), (right, right_global)| {
                right_global
                    .cmp(left_global)
                    .then_with(|| left.agent_id.as_ref().cmp(right.agent_id.as_ref()))
            })
            .map(|(source, _)| source)
    }

    pub fn set_pending_draft(
        &mut self,
        thread_id: ThreadId,
        service_id: String,
        attributes: SessionAttributes,
    ) {
        self.pending_drafts
            .insert(thread_id, (service_id, attributes));
    }

    pub fn pending_draft(&self, thread_id: ThreadId) -> Option<(String, SessionAttributes)> {
        self.pending_drafts.get(&thread_id).cloned()
    }

    pub fn service_group_for_thread(
        &self,
        source: &SessionSource,
        session_id: Option<&acp::SessionId>,
        thread_id: ThreadId,
    ) -> Option<(String, String)> {
        let pending = self
            .is_draft_creation_in_progress(thread_id)
            .then(|| self.pending_draft(thread_id))
            .flatten();
        let (service_id, attributes) = if let Some(pending) = pending {
            pending
        } else {
            match session_id {
                Some(session_id) => (
                    self.list_for_source(source)?.service_id()?.to_owned(),
                    self.attributes(source, session_id)?.clone(),
                ),
                None => self.pending_draft(thread_id)?,
            }
        };
        let group_id = attributes
            .get("gorynych/group")?
            .as_object()?
            .get("groupId")?
            .as_str()?;
        self.service_catalog(&service_id)?
            .iter()
            .any(|group| group.group_id == group_id)
            .then(|| (service_id, group_id.to_owned()))
    }

    pub fn begin_draft_creation(&mut self, thread_id: ThreadId) -> Rc<()> {
        self.creating_drafts
            .retain(|_, guard| guard.strong_count() > 0);
        let guard = Rc::new(());
        self.creating_drafts
            .insert(thread_id, Rc::downgrade(&guard));
        guard
    }

    pub fn is_draft_creation_in_progress(&self, thread_id: ThreadId) -> bool {
        self.creating_drafts
            .get(&thread_id)
            .is_some_and(|guard| guard.upgrade().is_some())
    }

    pub fn finish_pending_draft(&mut self, thread_id: ThreadId) {
        if !self.is_draft_creation_in_progress(thread_id) {
            self.pending_drafts.remove(&thread_id);
            self.creating_drafts.remove(&thread_id);
        }
    }

    pub fn apply_group(
        &mut self,
        service_id: &str,
        project_key: &str,
        group: SessionGroup,
        cx: &mut Context<Self>,
    ) {
        let service_wide = self.service_uses_global_groups(service_id);
        let key = CatalogKey::new(service_id, project_key, service_wide);
        if self.pending.contains(&key) {
            self.dirty.insert(key.clone());
        }
        let groups = self.catalogs.entry(key).or_default();
        if let Some(existing) = groups
            .iter_mut()
            .find(|existing| existing.group_id == group.group_id)
        {
            *existing = group;
        } else {
            groups.push(group);
        }
        if !service_wide {
            groups.sort_by(|left, right| {
                left.name
                    .cmp(&right.name)
                    .then(left.group_id.cmp(&right.group_id))
            });
        }
        cx.notify();
    }

    pub fn attributes(
        &self,
        source: &SessionSource,
        session_id: &acp::SessionId,
    ) -> Option<&SessionAttributes> {
        self.attributes.get(&(source.clone(), session_id.clone()))
    }

    pub fn set_attributes(
        &mut self,
        source: &SessionSource,
        session_id: acp::SessionId,
        attributes: SessionAttributes,
        cx: &mut Context<Self>,
    ) {
        let key = (source.clone(), session_id);
        if self.attributes.get(&key) != Some(&attributes) {
            self.attributes.insert(key, attributes);
            cx.notify();
        }
    }

    pub fn set_initial_attributes(
        &mut self,
        source: &SessionSource,
        session_id: acp::SessionId,
        attributes: SessionAttributes,
        cx: &mut Context<Self>,
    ) {
        if !self
            .attributes
            .contains_key(&(source.clone(), session_id.clone()))
        {
            self.set_attributes(source, session_id, attributes, cx);
        }
    }

    pub fn apply_listing(
        &mut self,
        source: &SessionSource,
        entries: impl IntoIterator<Item = (acp::SessionId, SessionAttributes)>,
        complete: bool,
        live_sessions: &HashSet<acp::SessionId>,
        cx: &mut Context<Self>,
    ) {
        let mut seen = HashSet::default();
        for (session_id, attributes) in entries {
            seen.insert(session_id.clone());
            self.set_attributes(source, session_id, attributes, cx);
        }
        if complete {
            let length = self.attributes.len();
            self.attributes.retain(|(entry_source, session_id), _| {
                entry_source != source
                    || seen.contains(session_id)
                    || live_sessions.contains(session_id)
            });
            if length != self.attributes.len() {
                cx.notify();
            }
        }
    }

    pub fn remove_group(
        &mut self,
        service_id: &str,
        project_key: &str,
        group_id: &str,
        cx: &mut Context<Self>,
    ) {
        let service_wide = self.service_uses_global_groups(service_id);
        let key = CatalogKey::new(service_id, project_key, service_wide);
        if self.pending.contains(&key) {
            self.dirty.insert(key.clone());
        }
        if let Some(groups) = self.catalogs.get_mut(&key) {
            groups.retain(|group| group.group_id != group_id);
        }
        self.remove_memberships(service_id, project_key, group_id, service_wide);
        cx.notify();
    }

    fn remove_memberships(
        &mut self,
        service_id: &str,
        project_key: &str,
        group_id: &str,
        service_wide: bool,
    ) {
        let sources = self
            .connections
            .iter()
            .filter_map(|(source, list)| {
                list.upgrade()
                    .filter(|list| list.service_id() == Some(service_id))
                    .map(|_| source.clone())
            })
            .collect::<HashSet<_>>();
        let matches = |attributes: &SessionAttributes| {
            attributes
                .get("gorynych/group")
                .and_then(|value| value.as_object())
                .is_some_and(|group| {
                    (service_wide
                        || group.get("projectKey").and_then(|value| value.as_str())
                            == Some(project_key))
                        && group.get("groupId").and_then(|value| value.as_str()) == Some(group_id)
                })
        };
        for ((source, _), attributes) in &mut self.attributes {
            if sources.contains(source) && matches(attributes) {
                attributes.remove("gorynych/group");
            }
        }
        for (pending_service, attributes) in self.pending_drafts.values_mut() {
            if pending_service == service_id && matches(attributes) {
                attributes.remove("gorynych/group");
            }
        }
    }

    pub fn catalog(&self, service_id: &str, project_key: &str) -> Option<&[SessionGroup]> {
        let service_wide = self.service_uses_global_groups(service_id);
        self.catalogs
            .get(&CatalogKey::new(service_id, project_key, service_wide))
            .map(Vec::as_slice)
    }

    pub fn service_catalog(&self, service_id: &str) -> Option<&[SessionGroup]> {
        self.catalogs
            .get(&CatalogKey::Service(service_id.to_owned()))
            .map(Vec::as_slice)
    }

    pub fn connected_service_catalogs(&self) -> Vec<(String, Vec<SessionGroup>)> {
        let mut service_ids = self
            .connections
            .values()
            .filter_map(Weak::upgrade)
            .filter(|list| list.is_alive() && list.supports_service_groups())
            .filter_map(|list| list.service_id().map(str::to_owned))
            .collect::<Vec<_>>();
        service_ids.sort();
        service_ids.dedup();
        service_ids
            .into_iter()
            .filter_map(|service_id| {
                let groups = self.service_catalog(&service_id)?.to_vec();
                Some((service_id, groups))
            })
            .collect()
    }

    pub fn is_moving(&self, service_id: &str) -> bool {
        self.moving.contains(service_id)
    }

    pub fn move_group(
        &mut self,
        service_id: &str,
        group_id: &str,
        direction: GroupMoveDirection,
        cx: &mut Context<Self>,
    ) -> Task<anyhow::Result<()>> {
        let Some(list) =
            self.list_for_service_with(service_id, |list| list.supports_service_groups())
        else {
            return Task::ready(Err(anyhow::anyhow!("service groups are unavailable")));
        };
        if !self.moving.insert(service_id.to_owned()) {
            return Task::ready(Err(anyhow::anyhow!("a group move is already in progress")));
        }
        cx.notify();
        let service_id = service_id.to_owned();
        let task = list.move_group(group_id, direction, cx);
        let (sender, receiver) = futures::channel::oneshot::channel();
        cx.spawn(async move |this, cx| {
            let result = task.await;
            let update = this.update(cx, |this, cx| {
                this.moving.remove(&service_id);
                this.refresh(list, String::new(), cx);
                cx.notify();
            });
            if let Err(result) = sender.send(update.and(result)) {
                match result {
                    Ok(()) => log::debug!("Group move completed after its caller was dropped"),
                    Err(error) => log::error!("Failed to move session group: {error:#}"),
                }
            }
        })
        .detach();
        cx.foreground_executor().spawn(async move {
            receiver
                .await
                .map_err(|error| anyhow::anyhow!("group move task failed: {error}"))?
        })
    }

    pub fn lists_for_host(
        &self,
        host: Option<&RemoteConnectionOptions>,
    ) -> Vec<Rc<dyn AgentSessionList>> {
        let mut seen = HashSet::default();
        let mut lists = self
            .connections
            .iter()
            .filter(|(source, _)| source.is_on_host(host))
            .filter_map(|(_, list)| list.upgrade())
            .filter(|list| list.is_alive())
            .collect::<Vec<_>>();
        lists.sort_by_key(|list| std::cmp::Reverse(list.supports_service_groups()));
        lists.retain(|list| {
            list.service_id()
                .is_some_and(|id| seen.insert(id.to_owned()))
        });
        lists
    }

    pub fn ensure_project(
        &mut self,
        host: Option<&RemoteConnectionOptions>,
        project_key: &str,
        cx: &mut Context<Self>,
    ) {
        for list in self.lists_for_host(host) {
            let project_key = if list.supports_service_groups() {
                ""
            } else {
                project_key
            };
            if list.service_id().is_some_and(|id| {
                !self.catalogs.contains_key(&CatalogKey::new(
                    id,
                    project_key,
                    list.supports_service_groups(),
                ))
            }) {
                self.refresh(list, project_key.to_owned(), cx);
            }
        }
    }

    pub fn refresh(
        &mut self,
        list: Rc<dyn AgentSessionList>,
        project_key: String,
        cx: &mut Context<Self>,
    ) {
        let Some(service_id) = list.service_id().map(str::to_owned) else {
            return;
        };
        let service_wide = list.supports_service_groups();
        let list = if list.is_alive() {
            list
        } else if let Some(live) = self.list_for_service_with(&service_id, |candidate| {
            candidate.supports_service_groups() == service_wide
        }) {
            live
        } else {
            return;
        };
        let project_key = if list.supports_service_groups() {
            String::new()
        } else {
            project_key
        };
        let key = CatalogKey::new(&service_id, &project_key, list.supports_service_groups());
        if !self.pending.insert(key.clone()) {
            self.dirty.insert(key);
            return;
        }
        let task = list.list_groups(&project_key, cx);
        cx.spawn(async move |this, cx| {
            let result = task.await;
            this.update(cx, |this, cx| {
                this.pending.remove(&key);
                if this.dirty.remove(&key) {
                    if let Some(latest) = this
                        .list_for_service_with(key.service_id(), |candidate| {
                            candidate.supports_service_groups() == service_wide
                        })
                    {
                        this.refresh(latest, project_key, cx);
                    } else if list.is_alive() {
                        this.refresh(list, project_key, cx);
                    }
                    return;
                }
                match result {
                    Ok(mut groups) => {
                        if !list.supports_service_groups() {
                            groups.sort_by(|left, right| {
                                left.name
                                    .cmp(&right.name)
                                    .then(left.group_id.cmp(&right.group_id))
                            });
                        }
                        let removed = this
                            .catalogs
                            .get(&key)
                            .map(|previous| {
                                previous
                                    .iter()
                                    .filter(|old| {
                                        !groups.iter().any(|new| new.group_id == old.group_id)
                                    })
                                    .map(|group| group.group_id.clone())
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default();
                        for group_id in removed {
                            this.remove_memberships(
                                key.service_id(),
                                key.project_key(),
                                &group_id,
                                matches!(key, CatalogKey::Service(_)),
                            );
                        }
                        this.catalogs.insert(key, groups);
                        cx.notify();
                    }
                    Err(error) => log::warn!("Failed to refresh session groups: {error:#}"),
                }
            })
            .ok();
        })
        .detach();
    }

    pub fn refresh_project(&mut self, project_key: &str, cx: &mut Context<Self>) {
        let lists = self
            .connections
            .values()
            .filter_map(Weak::upgrade)
            .filter(|list| list.is_alive())
            .collect::<Vec<_>>();
        for list in lists {
            self.refresh(list, project_key.to_owned(), cx);
        }
    }
}

pub fn attributes_from_meta(meta: Option<&acp::Meta>) -> Option<SessionAttributes> {
    meta?.get("gorynych/attributes")?.as_object().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp_thread::{AgentSessionListRequest, AgentSessionListResponse};
    use anyhow::Result;
    use gpui::Task;
    use project::AgentId;
    use std::any::Any;

    struct TestList;

    struct ServiceList {
        service_id: &'static str,
        moves: std::cell::Cell<usize>,
    }

    struct DelayedList {
        alive: std::cell::Cell<bool>,
        moves: std::cell::Cell<usize>,
        reads: std::cell::Cell<usize>,
        completed: Rc<std::cell::Cell<bool>>,
        response: std::cell::RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
    }

    impl AgentSessionList for DelayedList {
        fn is_alive(&self) -> bool {
            self.alive.get()
        }
        fn list_sessions(
            &self,
            _: AgentSessionListRequest,
            _: &mut App,
        ) -> Task<Result<AgentSessionListResponse>> {
            Task::ready(Ok(AgentSessionListResponse::new(Vec::new())))
        }
        fn supports_session_attributes(&self) -> bool {
            true
        }
        fn supports_groups(&self) -> bool {
            true
        }
        fn supports_service_groups(&self) -> bool {
            true
        }
        fn service_id(&self) -> Option<&str> {
            Some("shared")
        }
        fn list_groups(&self, _: &str, _: &mut App) -> Task<Result<Vec<SessionGroup>>> {
            self.reads.set(self.reads.get() + 1);
            Task::ready(Ok(vec![SessionGroup {
                group_id: "group".into(),
                name: if self.completed.get() {
                    "after"
                } else {
                    "before"
                }
                .into(),
            }]))
        }
        fn move_group(&self, _: &str, _: GroupMoveDirection, cx: &mut App) -> Task<Result<()>> {
            self.moves.set(self.moves.get() + 1);
            let Some(response) = self.response.borrow_mut().take() else {
                return Task::ready(Err(anyhow::anyhow!("unexpected move")));
            };
            let completed = self.completed.clone();
            cx.foreground_executor().spawn(async move {
                response.await?;
                completed.set(true);
                Ok(())
            })
        }
        fn into_any(self: Rc<Self>) -> Rc<dyn Any> {
            self
        }
    }

    #[gpui::test]
    async fn test_move_uses_live_connection_and_waits_for_response(cx: &mut gpui::TestAppContext) {
        let store = cx.new(|_| SessionGroups::default());
        let (sender, receiver) = futures::channel::oneshot::channel();
        let dead = Rc::new(DelayedList {
            alive: std::cell::Cell::new(true),
            moves: std::cell::Cell::new(0),
            reads: std::cell::Cell::new(0),
            completed: Rc::new(std::cell::Cell::new(false)),
            response: std::cell::RefCell::new(None),
        });
        let live = Rc::new(DelayedList {
            alive: std::cell::Cell::new(true),
            moves: std::cell::Cell::new(0),
            reads: std::cell::Cell::new(0),
            completed: Rc::new(std::cell::Cell::new(false)),
            response: std::cell::RefCell::new(Some(receiver)),
        });
        let dead_list: Rc<dyn AgentSessionList> = dead.clone();
        let live_list: Rc<dyn AgentSessionList> = live.clone();
        let dead_source = SessionSource::local(AgentId::new("dead"));
        let live_source = SessionSource::local(AgentId::new("live"));
        store.update(cx, |store, cx| {
            store.register(dead_source.clone(), &dead_list, cx);
            dead.alive.set(false);
            store.register(live_source.clone(), &live_list, cx);
        });
        cx.run_until_parked();
        let dead_reads = dead.reads.get();
        let live_reads = live.reads.get();
        store.update(cx, |store, cx| {
            assert!(store.live_list_for_source(&dead_source).is_none());
            assert_eq!(
                store.source_for_service("shared", None),
                Some(live_source.clone())
            );
            assert!(Rc::ptr_eq(
                &store.list_for_service("shared").expect("live list"),
                &live_list
            ));
            assert!(Rc::ptr_eq(&store.lists_for_host(None)[0], &live_list));
            store.refresh(dead_list.clone(), String::new(), cx);
        });
        cx.run_until_parked();
        assert_eq!(dead.reads.get(), dead_reads);
        assert!(live.reads.get() > live_reads);
        let reads_before_move = live.reads.get();
        let first = store.update(cx, |store, cx| {
            store.move_group("shared", "group", GroupMoveDirection::Up, cx)
        });
        cx.run_until_parked();
        assert!(store.read_with(cx, |store, _| store.is_moving("shared")));
        let duplicate = store.update(cx, |store, cx| {
            store.move_group("shared", "group", GroupMoveDirection::Down, cx)
        });
        assert!(duplicate.await.is_err());
        assert_eq!((dead.moves.get(), live.moves.get()), (0, 1));
        sender.send(()).expect("move is waiting");
        first.await.expect("move succeeded");
        cx.run_until_parked();
        assert!(!store.read_with(cx, |store, _| store.is_moving("shared")));
        assert!(live.reads.get() > reads_before_move);
        assert_eq!(
            store.read_with(cx, |store, _| store
                .service_catalog("shared")
                .expect("catalog")[0]
                .name
                .clone()),
            "after"
        );
    }

    impl AgentSessionList for ServiceList {
        fn list_sessions(
            &self,
            _: AgentSessionListRequest,
            _: &mut App,
        ) -> Task<Result<AgentSessionListResponse>> {
            Task::ready(Ok(AgentSessionListResponse::new(Vec::new())))
        }
        fn supports_session_attributes(&self) -> bool {
            true
        }
        fn supports_groups(&self) -> bool {
            true
        }
        fn supports_service_groups(&self) -> bool {
            true
        }
        fn service_id(&self) -> Option<&str> {
            Some(self.service_id)
        }
        fn list_groups(&self, _: &str, _: &mut App) -> Task<Result<Vec<SessionGroup>>> {
            let mut groups = vec![
                SessionGroup {
                    group_id: "z".into(),
                    name: self.service_id.into(),
                },
                SessionGroup {
                    group_id: "a".into(),
                    name: "Alphabetically first".into(),
                },
            ];
            if self.moves.get() > 0 {
                groups.reverse();
            }
            Task::ready(Ok(groups))
        }
        fn move_group(&self, _: &str, _: GroupMoveDirection, _: &mut App) -> Task<Result<()>> {
            self.moves.set(self.moves.get() + 1);
            Task::ready(Ok(()))
        }
        fn into_any(self: Rc<Self>) -> Rc<dyn Any> {
            self
        }
    }

    #[gpui::test]
    async fn test_service_catalog_order_is_shared_across_projects_and_move_is_single_flight(
        cx: &mut gpui::TestAppContext,
    ) {
        let store = cx.new(|_| SessionGroups::default());
        let first = Rc::new(ServiceList {
            service_id: "first",
            moves: std::cell::Cell::new(0),
        });
        let second = Rc::new(ServiceList {
            service_id: "second",
            moves: std::cell::Cell::new(0),
        });
        let first_list: Rc<dyn AgentSessionList> = first.clone();
        let second_list: Rc<dyn AgentSessionList> = second.clone();
        store.update(cx, |store, cx| {
            store.register(SessionSource::local(AgentId::new("first")), &first_list, cx);
            store.register(
                SessionSource::local(AgentId::new("second")),
                &second_list,
                cx,
            );
        });
        cx.run_until_parked();
        let source = SessionSource::local(AgentId::new("first"));
        let session_id = acp::SessionId::new("grouped");
        let thread_id = ThreadId::new();
        store.update(cx, |store, cx| {
            store.set_attributes(
                &source,
                session_id.clone(),
                serde_json::Map::from_iter([(
                    "gorynych/group".into(),
                    serde_json::json!({"groupId": "z"}),
                )]),
                cx,
            );
            assert_eq!(
                store.service_group_for_thread(&source, Some(&session_id), thread_id),
                Some(("first".into(), "z".into()))
            );
            let draft_id = ThreadId::new();
            store.set_pending_draft(
                draft_id,
                "first".into(),
                serde_json::Map::from_iter([(
                    "gorynych/group".into(),
                    serde_json::json!({"groupId": "missing"}),
                )]),
            );
            assert_eq!(
                store.service_group_for_thread(&source, None, draft_id),
                None
            );
            store.set_pending_draft(
                draft_id,
                "first".into(),
                serde_json::Map::from_iter([(
                    "gorynych/group".into(),
                    serde_json::json!({"groupId": "a"}),
                )]),
            );
            assert_eq!(
                store.service_group_for_thread(&source, None, draft_id),
                Some(("first".into(), "a".into()))
            );
        });
        store.read_with(cx, |store, _| {
            let catalogs = store.connected_service_catalogs();
            assert_eq!(
                catalogs
                    .iter()
                    .map(|(id, _)| id.as_str())
                    .collect::<Vec<_>>(),
                ["first", "second"]
            );
            assert_eq!(
                catalogs[0]
                    .1
                    .iter()
                    .map(|group| group.group_id.as_str())
                    .collect::<Vec<_>>(),
                ["z", "a"]
            );
            let first_project = store
                .catalog("first", "project-one")
                .expect("first catalog");
            assert_eq!(
                first_project,
                store.catalog("first", "project-two").expect("same catalog")
            );
            assert_eq!(
                first_project
                    .iter()
                    .map(|group| group.group_id.as_str())
                    .collect::<Vec<_>>(),
                ["z", "a"]
            );
            assert_eq!(
                store.service_catalog("second").expect("second catalog")[0].name,
                "second"
            );
        });
        let (first_move, duplicate_move) = store.update(cx, |store, cx| {
            let first_move = store.move_group("first", "z", GroupMoveDirection::Down, cx);
            let duplicate_move = store.move_group("first", "z", GroupMoveDirection::Down, cx);
            assert!(store.is_moving("first"));
            (first_move, duplicate_move)
        });
        assert!(duplicate_move.await.is_err());
        first_move.await.expect("move");
        cx.run_until_parked();
        assert_eq!(first.moves.get(), 1);
        assert!(!store.read_with(cx, |store, _| store.is_moving("first")));
        store.read_with(cx, |store, _| {
            assert_eq!(
                store.service_catalog("first").expect("refreshed catalog")[0].group_id,
                "a"
            );
        });
    }

    impl AgentSessionList for TestList {
        fn list_sessions(
            &self,
            _: AgentSessionListRequest,
            _: &mut App,
        ) -> Task<Result<AgentSessionListResponse>> {
            Task::ready(Ok(AgentSessionListResponse::new(Vec::new())))
        }
        fn supports_session_attributes(&self) -> bool {
            true
        }
        fn supports_groups(&self) -> bool {
            true
        }
        fn service_id(&self) -> Option<&str> {
            Some("service")
        }
        fn into_any(self: Rc<Self>) -> Rc<dyn Any> {
            self
        }
    }

    struct AuthoritativeList;
    impl AgentSessionList for AuthoritativeList {
        fn list_sessions(
            &self,
            _: AgentSessionListRequest,
            _: &mut App,
        ) -> Task<Result<AgentSessionListResponse>> {
            Task::ready(Ok(AgentSessionListResponse::new(Vec::new())))
        }
        fn supports_session_attributes(&self) -> bool {
            true
        }
        fn supports_groups(&self) -> bool {
            true
        }
        fn service_id(&self) -> Option<&str> {
            Some("service")
        }
        fn list_groups(&self, _: &str, _: &mut App) -> Task<Result<Vec<SessionGroup>>> {
            Task::ready(Ok(vec![SessionGroup {
                group_id: "group".into(),
                name: "newest".into(),
            }]))
        }
        fn into_any(self: Rc<Self>) -> Rc<dyn Any> {
            self
        }
    }

    #[gpui::test]
    fn test_refresh_after_late_mutation_response_restores_newer_catalog(
        cx: &mut gpui::TestAppContext,
    ) {
        let store = cx.new(|_| SessionGroups::default());
        let list: Rc<dyn AgentSessionList> = Rc::new(AuthoritativeList);
        store.update(cx, |store, cx| {
            store.apply_group(
                "service",
                "project",
                SessionGroup {
                    group_id: "group".into(),
                    name: "newest".into(),
                },
                cx,
            );
            // A mutation reply can arrive after that newer catalog snapshot.
            store.apply_group(
                "service",
                "project",
                SessionGroup {
                    group_id: "group".into(),
                    name: "stale".into(),
                },
                cx,
            );
            store.refresh(list, "project".into(), cx);
        });
        cx.run_until_parked();
        store.read_with(cx, |store, _| {
            assert_eq!(
                store.catalog("service", "project").expect("catalog")[0].name,
                "newest"
            )
        });
    }

    #[gpui::test]
    fn test_same_connection_keeps_catalog_and_live_draft_attributes(cx: &mut gpui::TestAppContext) {
        let store = cx.new(|_| SessionGroups::default());
        let list: Rc<dyn AgentSessionList> = Rc::new(TestList);
        let source = SessionSource::local(AgentId::new("agent"));
        let session_id = acp::SessionId::new("empty-draft");
        let attributes = serde_json::Map::from_iter([(
            "gorynych/group".into(),
            serde_json::json!({"projectKey":"project","groupId":"group"}),
        )]);
        store.update(cx, |store, cx| {
            store.register(source.clone(), &list, cx);
            store.apply_group(
                "service",
                "project",
                SessionGroup {
                    group_id: "group".into(),
                    name: "Empty".into(),
                },
                cx,
            );
            store.set_initial_attributes(&source, session_id.clone(), attributes.clone(), cx);
            store.register(source.clone(), &list, cx);
            store.apply_listing(
                &source,
                Vec::new(),
                true,
                &HashSet::from_iter([session_id.clone()]),
                cx,
            );
            assert_eq!(store.catalog("service", "project").map(<[_]>::len), Some(1));
            assert_eq!(store.attributes(&source, &session_id), Some(&attributes));
            let latest =
                serde_json::Map::from_iter([("gorynych/group".into(), serde_json::Value::Null)]);
            store.set_attributes(&source, session_id.clone(), latest.clone(), cx);
            store.set_initial_attributes(&source, session_id.clone(), attributes.clone(), cx);
            assert_eq!(store.attributes(&source, &session_id), Some(&latest));
            let other_session = acp::SessionId::new("other-project");
            let other_attributes = serde_json::Map::from_iter([(
                "gorynych/group".into(),
                serde_json::json!({"projectKey":"other","groupId":"group"}),
            )]);
            store.set_attributes(&source, session_id.clone(), attributes.clone(), cx);
            store.set_attributes(&source, other_session.clone(), other_attributes.clone(), cx);
            store.remove_group("service", "project", "group", cx);
            assert_eq!(
                store.attributes(&source, &session_id),
                Some(&SessionAttributes::new())
            );
            assert_eq!(
                store.attributes(&source, &other_session),
                Some(&other_attributes)
            );
            let replacement: Rc<dyn AgentSessionList> = Rc::new(TestList);
            store.register(source.clone(), &replacement, cx);
            assert_eq!(store.catalog("service", "project").map(<[_]>::len), Some(0));
        });
    }
}
