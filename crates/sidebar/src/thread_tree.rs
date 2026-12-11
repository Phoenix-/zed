//! Nests threads under the threads that spawned them.
//!
//! An agent may report that a session was started by another session (for
//! example, a coordinator that delegates to coders). Such child threads are
//! ordinary threads, but the sidebar shows them indented under their parent,
//! and a parent can be collapsed to hide its children.

use std::collections::{HashMap, HashSet};

use agent_client_protocol::v2::schema as acp;
use agent_ui::{
    ThreadId,
    session_auto_import::SessionSource,
    thread_metadata_store::{ThreadMetadata, ThreadMetadataStore},
    thread_parent_store::ThreadParentStore,
};
use chrono::{DateTime, Utc};
use gpui::{AnyElement, App, Context, Pixels, SharedString, px};
use project::AgentId;
use ui::prelude::*;

use crate::{
    DraftKind, ListEntry, SessionActivityStore, Sidebar, TerminalEntry, ThreadEntry,
    ThreadEntryWorkspace, fuzzy_match_positions, workspace_path_list,
};
use gpui::Entity;
use std::{path::PathBuf, sync::Arc};
use workspace::{ProjectGroupKey, Workspace};

const INDENT_PER_LEVEL: Pixels = px(12.);
const MAX_PARENT_TITLE_LEN: usize = 32;

/// How a thread row sits in its project group's thread tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ThreadTreeRow {
    pub depth: usize,
    pub child_count: usize,
    pub collapsed: bool,
    /// Whether any thread in the group is nested.
    pub in_tree_group: bool,
    /// For a thread whose parent isn't shown above it.
    pub parent_hint: Option<SharedString>,
}

pub(crate) struct TreeNode {
    pub agent_id: Option<AgentId>,
    pub host: Option<String>,
    pub service_id: Option<String>,
    pub session_id: Option<acp::SessionId>,
    pub parent_session_id: Option<acp::SessionId>,
    pub sort_time: DateTime<Utc>,
    pub collapsed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TreePlacement {
    pub index: usize,
    pub depth: usize,
    pub child_count: usize,
    /// The node names a parent that isn't one of the nodes.
    pub detached: bool,
}

/// Finds the node a node names as its parent. Sessions of different agents may
/// share an id, and a parent may belong to another agent than its child: a
/// parent of the child's agent wins, and another agent's node is accepted only
/// when it is the only one with that id.
fn resolve_parent(
    index: usize,
    nodes: &[TreeNode],
    index_by_session: &HashMap<&acp::SessionId, Vec<usize>>,
) -> Option<usize> {
    let node = &nodes[index];
    let candidates = index_by_session
        .get(node.parent_session_id.as_ref()?)?
        .iter()
        .copied()
        .filter(|candidate| *candidate != index)
        .filter(|candidate| nodes[*candidate].host == node.host)
        .filter(
            |candidate| match (&node.service_id, &nodes[*candidate].service_id) {
                (Some(child), Some(parent)) => child == parent,
                _ => true,
            },
        )
        .collect::<Vec<_>>();
    candidates
        .iter()
        .copied()
        .find(|candidate| nodes[*candidate].agent_id == node.agent_id)
        .or(match candidates.as_slice() {
            [only] => Some(*only),
            _ => None,
        })
}

/// Orders `nodes` so that each one follows its parent, most recent first among
/// siblings. A subtree is as recent as its most recent node. Descendants of
/// collapsed nodes are left out.
fn resolved_parents(nodes: &[TreeNode]) -> Vec<Option<usize>> {
    let mut index_by_session = HashMap::<&acp::SessionId, Vec<usize>>::new();
    for (index, node) in nodes.iter().enumerate() {
        if let Some(session_id) = node.session_id.as_ref() {
            index_by_session.entry(session_id).or_default().push(index);
        }
    }
    let mut parents = (0..nodes.len())
        .map(|index| resolve_parent(index, nodes, &index_by_session))
        .collect::<Vec<_>>();

    // A node is visited once, even for long chains. Break cycles without
    // discarding any of their rows.
    let mut state = vec![0u8; nodes.len()];
    for start in 0..nodes.len() {
        let mut chain = Vec::new();
        let mut current = Some(start);
        while let Some(index) = current {
            if state[index] != 0 {
                if state[index] == 1
                    && let Some(last) = chain.last()
                {
                    parents[*last] = None;
                }
                break;
            }
            state[index] = 1;
            chain.push(index);
            current = parents[index];
        }
        for index in chain {
            state[index] = 2;
        }
    }

    parents
}

pub(crate) fn nodes_for_threads(
    threads: &[std::sync::Arc<crate::ThreadEntry>],
    cx: &App,
) -> Vec<TreeNode> {
    let parent_store = ThreadParentStore::try_global(cx);
    let groups = agent_ui::session_groups::SessionGroups::try_global(cx);
    threads
        .iter()
        .map(|thread| {
            let source = SessionSource::of_thread(&thread.metadata);
            TreeNode {
                agent_id: Some(thread.metadata.agent_id.clone()),
                host: thread
                    .metadata
                    .remote_connection
                    .as_ref()
                    .map(remote::remote_connection_persistence_key),
                service_id: groups
                    .as_ref()
                    .and_then(|store| store.read(cx).list_for_source(&source))
                    .and_then(|list| list.service_id().map(str::to_owned)),
                session_id: thread.metadata.session_id.clone(),
                parent_session_id: thread.metadata.session_id.as_ref().and_then(|session_id| {
                    parent_store
                        .as_ref()?
                        .read(cx)
                        .parent_session_id(&source, session_id)
                        .cloned()
                }),
                sort_time: Sidebar::thread_display_time(&thread.metadata),
                collapsed: false,
            }
        })
        .collect()
}

/// Membership must follow parents before search or collapse can hide those parents.
pub(crate) fn root_indices(nodes: &[TreeNode]) -> Vec<usize> {
    let parents = resolved_parents(nodes);
    let mut roots = vec![None; nodes.len()];
    for start in 0..nodes.len() {
        let mut chain = Vec::new();
        let mut current = start;
        while roots[current].is_none() {
            chain.push(current);
            if let Some(parent) = parents[current] {
                current = parent;
            } else {
                roots[current] = Some(current);
                break;
            }
        }
        let root = roots[current].expect("acyclic parent chain has a root");
        for index in chain {
            roots[index] = Some(root);
        }
    }
    roots
        .into_iter()
        .map(|root| root.expect("root computed"))
        .collect()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DisplayPlacement {
    pub destination: Option<usize>,
    pub parent: Option<usize>,
}

/// Resolve ownership on the full graph: filtered nodes remain links, but only
/// visible ancestors with an actual display slot can take ownership.
pub(crate) fn display_placements(
    nodes: &[TreeNode],
    visible: &[bool],
    slots: &[Option<usize>],
) -> Vec<DisplayPlacement> {
    let parents = resolved_parents(nodes);
    let mut placements = vec![DisplayPlacement::default(); nodes.len()];
    let mut nearest: Vec<Option<usize>> = vec![None; nodes.len()];
    let mut done = vec![false; nodes.len()];
    for start in 0..nodes.len() {
        let mut chain = Vec::new();
        let mut current = Some(start);
        while let Some(index) = current {
            if done[index] {
                break;
            }
            chain.push(index);
            current = parents[index];
        }
        while let Some(index) = chain.pop() {
            let ancestor = parents[index].and_then(|parent| nearest[parent]);
            if visible[index] {
                let destination = ancestor
                    .and_then(|parent| placements[parent].destination)
                    .or(slots[index]);
                placements[index] = DisplayPlacement {
                    destination,
                    parent: ancestor
                        .filter(|parent| placements[*parent].destination == destination),
                };
                nearest[index] = if slots[index].is_some() {
                    Some(index)
                } else {
                    ancestor
                };
            } else {
                nearest[index] = ancestor;
            }
            done[index] = true;
        }
    }
    placements
}

pub(crate) struct GroupRows {
    pub key: ProjectGroupKey,
    pub label: SharedString,
    pub is_collapsed: bool,
    pub is_active: bool,
    pub threads: Vec<Arc<ThreadEntry>>,
    pub terminals: Vec<TerminalEntry>,
}

pub(crate) struct DisplayRows {
    pub labels: HashMap<ThreadId, SharedString>,
    pub parents: HashMap<ThreadId, acp::SessionId>,
    pub roots: HashMap<ThreadId, Arc<ThreadEntry>>,
    pub all_threads: Vec<Arc<ThreadEntry>>,
}

type ServiceGroupMembership = (String, String);
type ServiceCatalogs = Vec<(String, Vec<acp_thread::SessionGroup>)>;
type ServiceGroupThreads = HashMap<ServiceGroupMembership, Vec<Arc<ThreadEntry>>>;

pub(crate) fn service_labels(
    catalogs: &ServiceCatalogs,
    projects: &[GroupRows],
    cx: &App,
) -> HashMap<String, SharedString> {
    let Some(store) = agent_ui::session_groups::SessionGroups::try_global(cx) else {
        return HashMap::new();
    };
    let store = store.read(cx);
    let mut labels = HashMap::new();
    for (service_id, _) in catalogs {
        let label = if store.source_for_service(service_id, None).is_some() {
            "Local".to_string()
        } else {
            projects
                .iter()
                .filter_map(|project| project.key.host())
                .find(|host| store.source_for_service(service_id, Some(host)).is_some())
                .map(|host| host.display_name())
                .unwrap_or_else(|| service_id.clone())
        };
        labels.insert(service_id.clone(), label);
    }
    let mut counts = HashMap::<String, usize>::new();
    for label in labels.values() {
        *counts.entry(label.clone()).or_default() += 1;
    }
    labels
        .into_iter()
        .map(|(id, label)| {
            let label = if counts.get(&label).copied().unwrap_or_default() > 1 {
                format!("{label} ({id})")
            } else {
                label
            };
            (id, label.into())
        })
        .collect()
}

pub(crate) fn partition_service_groups(
    projects: &mut [GroupRows],
    roots: &HashMap<ThreadId, Arc<ThreadEntry>>,
    labels: &mut HashMap<ThreadId, SharedString>,
    cx: &App,
) -> (ServiceCatalogs, ServiceGroupThreads) {
    let Some(store) = agent_ui::session_groups::SessionGroups::try_global(cx) else {
        return (Vec::new(), HashMap::default());
    };
    let store = store.read(cx);
    let catalogs = store.connected_service_catalogs();
    let mut grouped: ServiceGroupThreads = HashMap::default();
    for project in projects {
        let project_label = project.label.clone();
        project.threads.retain(|thread| {
            let root = roots.get(&thread.metadata.thread_id).unwrap_or(thread);
            let source = SessionSource::of_thread(&root.metadata);
            let membership = store.service_group_for_thread(
                &source,
                root.metadata.session_id.as_ref(),
                root.metadata.thread_id,
            );
            if let Some(membership) = membership.filter(|(service_id, group_id)| {
                catalogs.iter().any(|(id, groups)| {
                    id == service_id && groups.iter().any(|group| &group.group_id == group_id)
                })
            }) {
                labels
                    .entry(thread.metadata.thread_id)
                    .or_insert_with(|| project_label.clone());
                grouped.entry(membership).or_default().push(thread.clone());
                false
            } else {
                true
            }
        });
    }
    (catalogs, grouped)
}

pub(crate) fn place_threads(
    group_rows: &mut Vec<GroupRows>,
    query: &str,
    include_matching_ancestors: bool,
    workspaces: &[Entity<Workspace>],
    seen_thread_ids: &HashSet<ThreadId>,
    path_detail_map: &HashMap<PathBuf, usize>,
    current_thread_ids: &mut HashSet<ThreadId>,
    current_session_ids: &mut HashSet<acp::SessionId>,
    make_thread_entry: &impl Fn(ThreadMetadata, ThreadEntryWorkspace) -> Arc<ThreadEntry>,
    cx: &App,
) -> DisplayRows {
    let mut visibility = Vec::new();
    for group in group_rows.iter_mut() {
        current_thread_ids.extend(group.threads.iter().map(|thread| thread.metadata.thread_id));
        current_session_ids.extend(
            group
                .threads
                .iter()
                .filter_map(|thread| thread.metadata.session_id.clone()),
        );
        {
            let workspace_matches =
                query.is_empty() || fuzzy_match_positions(&query, &group.label).is_some();
            for thread in &mut group.threads {
                let thread = Arc::make_mut(thread);
                thread.highlight_positions =
                    fuzzy_match_positions(&query, thread.metadata.display_title().as_ref())
                        .unwrap_or_default();
                let mut worktree_matched = false;
                for worktree in &mut thread.worktrees {
                    if let Some(positions) = worktree
                        .worktree_name
                        .as_ref()
                        .and_then(|name| fuzzy_match_positions(&query, name))
                    {
                        worktree.highlight_positions = positions;
                        worktree_matched = true;
                    }
                }
                visibility.push(
                    workspace_matches || !thread.highlight_positions.is_empty() || worktree_matched,
                );
            }
        }
    }

    let mut all_threads = group_rows
        .iter()
        .flat_map(|group| group.threads.iter().cloned())
        .collect::<Vec<_>>();
    let mut source_groups = group_rows
        .iter()
        .enumerate()
        .flat_map(|(index, group)| std::iter::repeat_n(Some(index), group.threads.len()))
        .collect::<Vec<_>>();
    let mut source_labels = group_rows
        .iter()
        .flat_map(|group| std::iter::repeat_n(group.label.clone(), group.threads.len()))
        .collect::<Vec<_>>();
    let mut source_keys = group_rows
        .iter()
        .flat_map(|group| std::iter::repeat_n(group.key.clone(), group.threads.len()))
        .collect::<Vec<_>>();
    if let Some(parent_store) = ThreadParentStore::try_global(cx) {
        let metadata_store = ThreadMetadataStore::global(cx);
        for metadata in metadata_store.read(cx).entries() {
            if metadata.archived
                || metadata.is_draft()
                || seen_thread_ids.contains(&metadata.thread_id)
            {
                continue;
            }
            let source = SessionSource::of_thread(metadata);
            let Some(session_id) = metadata.session_id.as_ref() else {
                continue;
            };
            let has_parent = parent_store
                .read(cx)
                .parent_session_id(&source, session_id)
                .is_some();
            let key = ProjectGroupKey::from_worktree_paths(
                &metadata.worktree_paths,
                metadata.remote_connection.clone(),
            );
            if key.path_list().is_empty() {
                continue;
            }
            let label = key.display_name(&path_detail_map);
            let workspace = workspaces
                .iter()
                .find(|workspace| {
                    workspace_path_list(workspace, cx) == *metadata.folder_paths()
                        && metadata.matches_remote_connection(
                            workspace
                                .read(cx)
                                .project()
                                .read(cx)
                                .remote_connection_options(cx),
                        )
                })
                .map(|workspace| ThreadEntryWorkspace::Open(workspace.clone()))
                .unwrap_or_else(|| ThreadEntryWorkspace::Closed {
                    folder_paths: metadata.folder_paths().clone(),
                    project_group_key: key.clone(),
                });
            let mut thread = make_thread_entry(metadata.clone(), workspace);
            if let Some(status) = SessionActivityStore::try_global(cx)
                .and_then(|store| store.read(cx).status(&source, session_id))
            {
                Arc::make_mut(&mut thread).status = status;
            }
            let mut matches_query = query.is_empty();
            if !query.is_empty() {
                let row = Arc::make_mut(&mut thread);
                row.highlight_positions =
                    fuzzy_match_positions(&query, row.metadata.display_title().as_ref())
                        .unwrap_or_default();
                let mut worktree_matched = false;
                for worktree in &mut row.worktrees {
                    if let Some(positions) = worktree
                        .worktree_name
                        .as_ref()
                        .and_then(|name| fuzzy_match_positions(&query, name))
                    {
                        worktree.highlight_positions = positions;
                        worktree_matched = true;
                    }
                }
                matches_query = fuzzy_match_positions(&query, &label).is_some()
                    || !row.highlight_positions.is_empty()
                    || worktree_matched;
            }
            all_threads.push(thread);
            source_groups.push(None);
            source_labels.push(label);
            source_keys.push(key);
            visibility.push(has_parent && matches_query);
        }
    }
    let nodes = nodes_for_threads(&all_threads, cx);
    if include_matching_ancestors && !query.is_empty() {
        let parents = resolved_parents(&nodes);
        for index in 0..nodes.len() {
            if visibility[index] {
                let mut parent = parents[index];
                while let Some(ancestor) = parent {
                    if visibility[ancestor] {
                        break;
                    }
                    visibility[ancestor] = true;
                    parent = parents[ancestor];
                }
            }
        }
    }
    let root_indices = root_indices(&nodes);
    let roots = all_threads
        .iter()
        .enumerate()
        .map(|(index, thread)| {
            (
                thread.metadata.thread_id,
                all_threads[root_indices[index]].clone(),
            )
        })
        .collect();
    let placements = display_placements(&nodes, &visibility, &source_groups);
    let all_group_threads = all_threads.clone();
    for group in group_rows.iter_mut() {
        group.threads.clear();
    }
    let mut display_origin_labels = HashMap::new();
    let mut display_parents = HashMap::new();
    for (index, thread) in all_threads.into_iter().enumerate() {
        if !visibility[index] {
            continue;
        }
        let Some(destination) = placements[index].destination else {
            continue;
        };
        if source_keys[index] != group_rows[destination].key {
            display_origin_labels.insert(thread.metadata.thread_id, source_labels[index].clone());
        }
        if let Some(parent) = placements[index].parent
            && let Some(parent_session) = nodes[parent].session_id.clone()
        {
            display_parents.insert(thread.metadata.thread_id, parent_session);
        }
        current_thread_ids.insert(thread.metadata.thread_id);
        if let Some(session_id) = &thread.metadata.session_id {
            current_session_ids.insert(session_id.clone());
        }
        group_rows[destination].threads.push(thread);
    }

    DisplayRows {
        labels: display_origin_labels,
        parents: display_parents,
        roots,
        all_threads: all_group_threads,
    }
}
pub(crate) fn arrange(nodes: &[TreeNode]) -> Vec<TreePlacement> {
    let parents = resolved_parents(nodes);
    let mut children = vec![Vec::new(); nodes.len()];
    let mut roots = Vec::new();
    for (index, parent) in parents.iter().enumerate() {
        match parent {
            Some(parent) => children[*parent].push(index),
            None => roots.push(index),
        }
    }

    let mut subtree_times = nodes.iter().map(|node| node.sort_time).collect::<Vec<_>>();
    let mut stack = roots.clone();
    let mut order = Vec::with_capacity(nodes.len());
    while let Some(index) = stack.pop() {
        order.push(index);
        stack.extend(children[index].iter().copied());
    }
    for index in order.into_iter().rev() {
        if let Some(parent) = parents[index] {
            subtree_times[parent] = subtree_times[parent].max(subtree_times[index]);
        }
    }
    let by_recency = |a: &usize, b: &usize| {
        subtree_times[*b]
            .cmp(&subtree_times[*a])
            .then_with(|| a.cmp(b))
    };
    roots.sort_by(by_recency);
    for siblings in &mut children {
        siblings.sort_by(by_recency);
    }

    let mut placements = Vec::with_capacity(nodes.len());
    let mut stack = roots
        .into_iter()
        .rev()
        .map(|index| (index, 0))
        .collect::<Vec<_>>();
    while let Some((index, depth)) = stack.pop() {
        placements.push(TreePlacement {
            index,
            depth,
            child_count: children[index].len(),
            detached: nodes[index].parent_session_id.is_some() && parents[index].is_none(),
        });
        // Like a collapsed project group, a collapsed thread hides all of its
        // descendants, the active thread included.
        if !nodes[index].collapsed {
            stack.extend(
                children[index]
                    .iter()
                    .rev()
                    .map(|child| (*child, depth + 1)),
            );
        }
    }
    placements
}

/// Nests the rows of one project group, pushed to `entries` from `group_start`
/// on, and records how each thread sits in the tree.
pub(crate) fn nest_group_rows(
    entries: &mut Vec<ListEntry>,
    group_start: usize,
    collapsed_threads: &HashSet<ThreadId>,
    tree_rows: &mut HashMap<ThreadId, ThreadTreeRow>,
    display_parents: &HashMap<ThreadId, acp::SessionId>,
    cx: &App,
) {
    let Some(parent_store) = ThreadParentStore::try_global(cx) else {
        return;
    };
    let parent_store = parent_store.read(cx);
    let parent_of = |entry: &ListEntry| match entry {
        ListEntry::Thread(thread) => thread
            .metadata
            .session_id
            .as_ref()
            .and_then(|session_id| {
                parent_store
                    .parent_session_id(&SessionSource::of_thread(&thread.metadata), session_id)
            })
            .cloned(),
        ListEntry::Terminal(_)
        | ListEntry::ProjectHeader { .. }
        | ListEntry::ProjectsSection
        | ListEntry::SessionGroupHeader { .. } => None,
    };
    if !entries[group_start..]
        .iter()
        .any(|entry| parent_of(entry).is_some())
    {
        return;
    }

    let rows = entries.split_off(group_start);
    let nodes = rows
        .iter()
        .map(|entry| match entry {
            ListEntry::Thread(thread) => TreeNode {
                agent_id: Some(thread.metadata.agent_id.clone()),
                host: thread
                    .metadata
                    .remote_connection
                    .as_ref()
                    .map(remote::remote_connection_persistence_key),
                service_id: agent_ui::session_groups::SessionGroups::try_global(cx)
                    .and_then(|store| {
                        store
                            .read(cx)
                            .list_for_source(&SessionSource::of_thread(&thread.metadata))
                    })
                    .and_then(|list| list.service_id().map(str::to_owned)),
                session_id: thread.metadata.session_id.clone(),
                parent_session_id: display_parents
                    .get(&thread.metadata.thread_id)
                    .cloned()
                    .or_else(|| parent_of(entry)),
                sort_time: if thread.draft == Some(DraftKind::Empty) {
                    DateTime::<Utc>::MAX_UTC
                } else {
                    Sidebar::thread_display_time(&thread.metadata)
                },
                collapsed: collapsed_threads.contains(&thread.metadata.thread_id),
            },
            ListEntry::Terminal(terminal) => TreeNode {
                agent_id: None,
                host: None,
                service_id: None,
                session_id: None,
                parent_session_id: None,
                sort_time: terminal.metadata.created_at,
                collapsed: false,
            },
            ListEntry::ProjectHeader { .. }
            | ListEntry::ProjectsSection
            | ListEntry::SessionGroupHeader { .. } => TreeNode {
                agent_id: None,
                host: None,
                service_id: None,
                session_id: None,
                parent_session_id: None,
                sort_time: DateTime::<Utc>::MAX_UTC,
                collapsed: false,
            },
        })
        .collect::<Vec<_>>();
    let placements = arrange(&nodes);
    // A collapsed parent shows no children but still needs its disclosure.
    let in_tree_group = placements
        .iter()
        .any(|placement| placement.depth > 0 || placement.child_count > 0);

    let metadata_store = ThreadMetadataStore::global(cx).read(cx);
    let mut rows = rows.into_iter().map(Some).collect::<Vec<_>>();
    for placement in placements {
        let Some(entry) = rows[placement.index].take() else {
            continue;
        };
        if let ListEntry::Thread(thread) = &entry {
            let parent_hint = placement
                .detached
                .then(|| nodes[placement.index].parent_session_id.as_ref())
                .flatten()
                .map(|parent| parent_hint(parent_title(metadata_store, &thread.metadata, parent)));
            if in_tree_group || parent_hint.is_some() {
                tree_rows.insert(
                    thread.metadata.thread_id,
                    ThreadTreeRow {
                        depth: placement.depth,
                        child_count: placement.child_count,
                        collapsed: nodes[placement.index].collapsed,
                        in_tree_group,
                        parent_hint,
                    },
                );
            }
        }
        entries.push(entry);
    }
}

/// Looks the parent up among all threads, by the same rule as `resolve_parent`,
/// and returns its title and whether it is archived.
fn parent_title(
    metadata_store: &ThreadMetadataStore,
    child: &ThreadMetadata,
    parent_session_id: &acp::SessionId,
) -> Option<(SharedString, bool)> {
    let candidates = metadata_store
        .entries()
        .filter(|thread| thread.session_id.as_ref() == Some(parent_session_id))
        .filter(|thread| thread.matches_remote_connection(child.remote_connection.as_ref()))
        .collect::<Vec<_>>();
    candidates
        .iter()
        .find(|thread| thread.agent_id == child.agent_id)
        .or(match candidates.as_slice() {
            [only] => Some(only),
            _ => None,
        })
        .map(|thread| (thread.display_title(), thread.archived))
}

/// Whether two entries, from different builds of the list, show the same row.
pub(crate) fn is_same_row(a: &ListEntry, b: &ListEntry) -> bool {
    match (a, b) {
        (ListEntry::ProjectHeader { key: a, .. }, ListEntry::ProjectHeader { key: b, .. }) => {
            a == b
        }
        (
            ListEntry::SessionGroupHeader { key: a, .. },
            ListEntry::SessionGroupHeader { key: b, .. },
        ) => a == b,
        (ListEntry::Thread(a), ListEntry::Thread(b)) => {
            a.metadata.thread_id == b.metadata.thread_id
        }
        (ListEntry::Terminal(a), ListEntry::Terminal(b)) => {
            a.metadata.terminal_id == b.metadata.terminal_id
        }
        _ => false,
    }
}

/// An archived parent isn't in the sidebar, so the hint says where it went.
fn parent_hint(parent: Option<(SharedString, bool)>) -> SharedString {
    match parent {
        Some((title, archived)) => {
            let title = util::truncate_and_trailoff(&title, MAX_PARENT_TITLE_LEN);
            if archived {
                format!("from {title} (archived)").into()
            } else {
                format!("from {title}").into()
            }
        }
        None => "from an unknown thread".into(),
    }
}

impl Sidebar {
    pub(crate) fn thread_parent_hint(&self, thread_id: &ThreadId) -> Option<SharedString> {
        self.contents
            .thread_tree
            .get(thread_id)
            .and_then(|row| row.parent_hint.clone())
    }

    pub(crate) fn toggle_thread_tree(&mut self, thread_id: ThreadId, cx: &mut Context<Self>) {
        if !self.collapsed_thread_trees.remove(&thread_id) {
            self.collapsed_thread_trees.insert(thread_id);
        }
        let selected = self
            .selection
            .and_then(|ix| self.contents.entries.get(ix))
            .cloned();
        self.update_entries(cx);
        // The rows below the toggled thread move. The selection stays on its
        // row, or moves to the toggled thread when that row is now hidden.
        if let Some(selected) = selected {
            let entries = &self.contents.entries;
            let is_toggled_thread = |entry: &ListEntry| match entry {
                ListEntry::Thread(thread) => thread.metadata.thread_id == thread_id,
                ListEntry::Terminal(_)
                | ListEntry::ProjectHeader { .. }
                | ListEntry::ProjectsSection
                | ListEntry::SessionGroupHeader { .. } => false,
            };
            self.selection = entries
                .iter()
                .position(|entry| is_same_row(entry, &selected))
                .or_else(|| entries.iter().position(is_toggled_thread));
        }
    }

    fn selected_thread_tree_row(&self, ix: usize) -> Option<(ThreadId, ThreadTreeRow)> {
        let ListEntry::Thread(thread) = self.contents.entries.get(ix)? else {
            return None;
        };
        let thread_id = thread.metadata.thread_id;
        let row = self.contents.thread_tree.get(&thread_id)?.clone();
        Some((thread_id, row))
    }

    fn select_entry(&mut self, ix: usize, cx: &mut Context<Self>) {
        self.selection = Some(ix);
        self.list_state.scroll_to_reveal_item(ix);
        cx.notify();
    }

    /// Expands a collapsed parent thread, or moves to the first child of an
    /// expanded one. Returns whether the selected row is such a parent.
    pub(crate) fn expand_selected_thread_tree(
        &mut self,
        ix: usize,
        cx: &mut Context<Self>,
    ) -> bool {
        let Some((thread_id, row)) = self.selected_thread_tree_row(ix) else {
            return false;
        };
        if row.child_count == 0 {
            return false;
        }
        if row.collapsed {
            self.toggle_thread_tree(thread_id, cx);
        } else if ix + 1 < self.contents.entries.len() {
            self.select_entry(ix + 1, cx);
        }
        true
    }

    /// Collapses an expanded parent thread, or moves from a child thread to its
    /// parent. Returns whether either applied.
    pub(crate) fn collapse_selected_thread_tree(
        &mut self,
        ix: usize,
        cx: &mut Context<Self>,
    ) -> bool {
        let Some((thread_id, row)) = self.selected_thread_tree_row(ix) else {
            return false;
        };
        if row.child_count > 0 && !row.collapsed {
            self.toggle_thread_tree(thread_id, cx);
            return true;
        }
        if row.depth == 0 {
            return false;
        }
        let parent_ix = (0..ix).rev().find(|candidate| {
            self.selected_thread_tree_row(*candidate)
                .is_some_and(|(_, candidate)| candidate.depth < row.depth)
        });
        match parent_ix {
            Some(parent_ix) => {
                self.select_entry(parent_ix, cx);
                true
            }
            None => false,
        }
    }

    pub(crate) fn render_thread_tree_row(
        &self,
        thread_id: ThreadId,
        row: AnyElement,
    ) -> AnyElement {
        let Some(tree) = self
            .contents
            .thread_tree
            .get(&thread_id)
            .filter(|tree| tree.in_tree_group)
        else {
            return row;
        };
        h_flex()
            .w_full()
            .items_start()
            .pl(INDENT_PER_LEVEL * tree.depth as f32)
            .child(div().flex_1().min_w_0().child(row))
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(session: &str, parent: Option<&str>, minute: u32) -> TreeNode {
        agent_node("agent", session, parent, minute)
    }

    fn agent_node(agent: &str, session: &str, parent: Option<&str>, minute: u32) -> TreeNode {
        TreeNode {
            agent_id: Some(AgentId::new(agent)),
            host: None,
            service_id: None,
            session_id: Some(acp::SessionId::new(session)),
            parent_session_id: parent.map(acp::SessionId::new),
            sort_time: DateTime::parse_from_rfc3339(&format!("2026-11-07T10:{minute:02}:00Z"))
                .expect("timestamp")
                .with_timezone(&Utc),
            collapsed: false,
        }
    }

    fn outline(nodes: &[TreeNode]) -> Vec<String> {
        arrange(nodes)
            .into_iter()
            .map(|placement| {
                let node = &nodes[placement.index];
                let mut line = format!(
                    "{}{}",
                    "  ".repeat(placement.depth),
                    node.session_id.as_ref().map_or("-", |id| id.0.as_ref())
                );
                if placement.child_count > 0 {
                    line.push_str(&format!(" ({})", placement.child_count));
                }
                if placement.detached {
                    line.push_str(" [detached]");
                }
                line
            })
            .collect()
    }

    #[test]
    fn test_nests_children_newest_first() {
        let nodes = vec![
            node("solo", None, 50),
            node("coder-1", Some("coordinator"), 20),
            node("coordinator", None, 10),
            node("coder-2", Some("coordinator"), 30),
            node("reviewer", Some("coder-1"), 25),
        ];
        assert_eq!(
            outline(&nodes),
            [
                "solo",
                "coordinator (2)",
                "  coder-2",
                "  coder-1 (1)",
                "    reviewer",
            ]
        );
    }

    #[test]
    fn test_group_roots_follow_cross_agent_parent_and_reattach_orphan() {
        let mut nodes = vec![
            agent_node("coder", "child", Some("parent"), 20),
            agent_node("reviewer", "grandchild", Some("child"), 30),
        ];
        assert_eq!(root_indices(&nodes), [0, 0]);
        nodes.push(agent_node("coordinator", "parent", None, 10));
        assert_eq!(root_indices(&nodes), [2, 2, 2]);
    }

    #[test]
    fn test_parent_from_another_service_does_not_attach() {
        let mut child = agent_node("coder", "child", Some("parent"), 20);
        child.service_id = Some("service-a".into());
        let mut parent = agent_node("coordinator", "parent", None, 10);
        parent.service_id = Some("service-b".into());
        assert_eq!(root_indices(&[child, parent]), [0, 1]);
    }

    #[test]
    fn test_parent_from_another_host_does_not_attach() {
        let mut child = node("child", Some("parent"), 20);
        child.host = Some("remote-a".into());
        let mut parent = node("parent", None, 10);
        parent.host = Some("remote-b".into());
        assert_eq!(root_indices(&[child, parent]), [0, 1]);
    }

    #[test]
    fn test_display_placements_skip_filtered_and_unslotted_ancestors() {
        let nodes = vec![
            node("a", None, 1),
            node("b", Some("a"), 2),
            node("c", Some("b"), 3),
        ];
        let placements =
            display_placements(&nodes, &[true, false, true], &[Some(0), Some(1), Some(2)]);
        assert_eq!(
            placements[2],
            DisplayPlacement {
                destination: Some(0),
                parent: Some(0),
            }
        );

        let placements = display_placements(&nodes, &[true, true, true], &[None, Some(1), Some(2)]);
        assert_eq!(
            placements[1],
            DisplayPlacement {
                destination: Some(1),
                parent: None,
            }
        );
        assert_eq!(
            placements[2],
            DisplayPlacement {
                destination: Some(1),
                parent: Some(1),
            }
        );

        let placements = display_placements(&nodes, &[true, true, true], &[Some(0), None, Some(2)]);
        assert_eq!(placements[1].parent, Some(0));
        assert_eq!(placements[2].parent, Some(0));
        assert_eq!(placements[2].destination, Some(0));

        let placements = display_placements(&nodes, &[true, false, true], &[None, None, None]);
        assert_eq!(placements[2].destination, None);

        let placements = display_placements(&nodes, &[false, true, false], &[None, None, Some(2)]);
        assert_eq!(
            placements[1],
            DisplayPlacement {
                destination: None,
                parent: None,
            }
        );
    }

    #[test]
    fn test_long_parent_chains_have_linear_resolution() {
        let nodes = (0usize..10000)
            .map(|index| {
                let session = format!("s{index}");
                let parent = index.checked_sub(1).map(|parent| format!("s{parent}"));
                TreeNode {
                    agent_id: Some(AgentId::new("agent")),
                    host: None,
                    service_id: None,
                    session_id: Some(acp::SessionId::new(session)),
                    parent_session_id: parent.map(acp::SessionId::new),
                    sort_time: Utc::now(),
                    collapsed: false,
                }
            })
            .collect::<Vec<_>>();
        let roots = root_indices(&nodes);
        assert!(roots.iter().all(|root| *root == 0));
        assert_eq!(arrange(&nodes).len(), nodes.len());
        let slots = vec![Some(0); nodes.len()];
        let placements = display_placements(&nodes, &vec![true; nodes.len()], &slots);
        assert_eq!(
            placements
                .last()
                .and_then(|placement| placement.destination),
            Some(0)
        );
    }

    #[test]
    fn test_subtrees_are_as_recent_as_their_newest_thread() {
        let nodes = vec![
            node("recent", None, 40),
            node("coordinator", None, 10),
            node("busy-child", Some("coordinator"), 55),
        ];
        assert_eq!(
            outline(&nodes),
            ["coordinator (1)", "  busy-child", "recent"]
        );
    }

    #[test]
    fn test_threads_with_missing_parents_stay_at_the_top_level() {
        let nodes = vec![
            node("orphan", Some("elsewhere"), 30),
            node("plain", None, 20),
        ];
        assert_eq!(outline(&nodes), ["orphan [detached]", "plain"]);
    }

    #[test]
    fn test_collapsed_threads_hide_their_descendants() {
        let mut nodes = vec![
            node("coordinator", None, 10),
            node("coder", Some("coordinator"), 20),
            node("reviewer", Some("coder"), 30),
            node("other", None, 5),
        ];
        nodes[0].collapsed = true;
        assert_eq!(outline(&nodes), ["coordinator (1)", "other"]);
        nodes[0].collapsed = false;
        nodes[1].collapsed = true;
        assert_eq!(outline(&nodes), ["coordinator (1)", "  coder (1)", "other"]);
    }

    #[test]
    fn test_parents_of_other_agents_resolve_when_unambiguous() {
        // A Kimi coder started by a Claude coordinator.
        let nodes = vec![
            agent_node("claude", "coordinator", None, 10),
            agent_node("kimi", "coder", Some("coordinator"), 20),
        ];
        assert_eq!(outline(&nodes), ["coordinator (1)", "  coder"]);

        // With two candidates, the child's own agent wins.
        let nodes = vec![
            agent_node("claude", "s1", None, 10),
            agent_node("kimi", "s1", None, 11),
            agent_node("kimi", "coder", Some("s1"), 20),
        ];
        assert_eq!(outline(&nodes), ["s1 (1)", "  coder", "s1"]);
        assert_eq!(arrange(&nodes)[0].index, 1);

        // Two candidates of other agents are ambiguous.
        let nodes = vec![
            agent_node("claude", "s1", None, 10),
            agent_node("codex", "s1", None, 11),
            agent_node("kimi", "coder", Some("s1"), 20),
        ];
        assert_eq!(outline(&nodes), ["coder [detached]", "s1", "s1"]);
    }

    #[test]
    fn test_cycles_do_not_hide_threads() {
        let nodes = vec![
            node("a", Some("c"), 10),
            node("b", Some("a"), 20),
            node("c", Some("b"), 30),
            node("self", Some("self"), 5),
        ];
        let placements = arrange(&nodes);
        assert_eq!(placements.len(), nodes.len());
        assert_eq!(
            placements
                .iter()
                .filter(|placement| placement.depth == 0)
                .count(),
            2
        );
    }

    #[test]
    fn test_parent_hint() {
        assert_eq!(
            parent_hint(Some(("Coordinator".into(), false))).as_ref(),
            "from Coordinator"
        );
        assert_eq!(
            parent_hint(Some(("Coordinator".into(), true))).as_ref(),
            "from Coordinator (archived)"
        );
        assert_eq!(parent_hint(None).as_ref(), "from an unknown thread");
    }
}
