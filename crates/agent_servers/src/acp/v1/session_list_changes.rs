//! Gorynych extensions to the session list, each advertised in the `_meta` of the
//! agent's capabilities, as ACP does for custom capabilities. Earlier Gorynych
//! releases advertised them in the `_meta` of the `initialize` response, which is
//! still read when the capabilities don't name a flag.
//!
//! ACP has no notification for changes to `session/list`, so clients have to poll it;
//! Gorynych pushes them with `_gorynych/sessions_changed`. It also keeps an archived
//! flag for its sessions, which clients set with `_gorynych/archive`.

use agent_client_protocol::{
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, v1::schema as acp, v2::schema as acp_v2,
};
use anyhow::{Result, anyhow};
use gpui::{App, AsyncApp, Task};
use serde::{Deserialize, Serialize};

use super::{AcpSessionList, ClientContext};

/// Key in the agent capabilities `_meta` that advertises [`SessionsChangedNotification`].
pub const SESSIONS_CHANGED_META_KEY: &str = "gorynych/sessionsChanged";

/// Key in the agent capabilities `_meta` that advertises the session archive:
/// archived flags in the `_meta` of sessions, listings that include archived
/// sessions on request, and [`ArchiveSessionRequest`].
pub const ARCHIVE_META_KEY: &str = "gorynych/archive";

/// Archives or restores a session. Archiving neither closes nor unloads it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/archive", response = serde_json::Value)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveSessionRequest {
    pub session_id: String,
    pub archived: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "_gorynych/sessions_changed")]
#[serde(rename_all = "camelCase")]
pub struct SessionsChangedNotification {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub change: SessionChange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionChange {
    Added,
    Updated,
    Removed,
    Refresh,
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
fn advertises_sessions_changed(
    capabilities: &acp::AgentCapabilities,
    response_meta: Option<&acp::Meta>,
) -> bool {
    advertises(
        capabilities.meta.as_ref(),
        response_meta,
        SESSIONS_CHANGED_META_KEY,
    )
}

#[cfg(test)]
fn advertises_archive(
    capabilities: &acp::AgentCapabilities,
    response_meta: Option<&acp::Meta>,
) -> bool {
    advertises(capabilities.meta.as_ref(), response_meta, ARCHIVE_META_KEY)
}

/// Reads a flag from the capabilities `_meta`, falling back to the `_meta` of the
/// `initialize` response.
fn advertises(
    capabilities: Option<&acp::Meta>,
    response_meta: Option<&acp::Meta>,
    key: &str,
) -> bool {
    let flag = |meta: Option<&acp::Meta>| {
        meta.and_then(|meta| meta.get(key))
            .and_then(|value| value.as_bool())
    };
    flag(capabilities)
        .or_else(|| flag(response_meta))
        .unwrap_or(false)
}

pub(in crate::acp) fn handle_sessions_changed(
    notification: SessionsChangedNotification,
    _cx: &mut AsyncApp,
    context: &ClientContext,
) {
    let Some(session_list) = context.session_list.borrow().clone() else {
        log::debug!("Ignoring a session list change from an agent without session/list");
        return;
    };
    session_list.apply_change(notification);
}

impl AcpSessionList {
    pub(super) fn configure_extensions(
        &mut self,
        capabilities: Option<&acp::Meta>,
        response_meta: Option<&acp::Meta>,
    ) {
        self.notifies_changes = advertises(capabilities, response_meta, SESSIONS_CHANGED_META_KEY);
        self.supports_archive = advertises(capabilities, response_meta, ARCHIVE_META_KEY);
        self.supports_session_state = super::session_state::advertises_meta(capabilities);
        self.supports_session_attributes =
            advertises(capabilities, None, "gorynych/sessionAttributes");
        self.supports_groups = advertises(capabilities, None, "gorynych/groups");
        self.supports_service_groups = advertises(capabilities, None, "gorynych/serviceGroups");
        self.service_id = response_meta
            .and_then(|meta| meta.get("gorynych/serviceId"))
            .and_then(|value| value.as_str())
            .map(str::to_owned);
    }

    fn apply_change(&self, notification: SessionsChangedNotification) {
        // The list holds a receiver of its own, so the channel stays open: without a
        // watcher, every change would queue for the life of the connection. A
        // watcher lists the sessions when it starts, so it misses nothing.
        if self.updates_tx.receiver_count() <= 1 {
            return;
        }
        let update = match notification.change {
            SessionChange::Removed => {
                let Some(session_id) = notification.session_id else {
                    return;
                };
                acp_thread::SessionListUpdate::SessionRemoved {
                    session_id: acp_v2::SessionId::new(session_id),
                }
            }
            _ => acp_thread::SessionListUpdate::Refresh,
        };
        if let Err(error) = self.updates_tx.try_send(update) {
            log::warn!("Failed to forward a session list change: {error}");
        }
    }

    pub(super) fn send_archive_request(
        &self,
        session_id: &acp_v2::SessionId,
        archived: bool,
        cx: &mut App,
    ) -> Task<Result<()>> {
        if !self.supports_archive {
            return Task::ready(Err(anyhow!("the agent has no session archive")));
        }
        let connection = self.connection.clone();
        let request = ArchiveSessionRequest {
            session_id: session_id.0.to_string(),
            archived,
        };
        cx.foreground_executor().spawn(async move {
            connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_group_requests_omit_project_and_accept_empty_change() {
        assert_eq!(
            serde_json::to_value(ListGroupsRequest { project_key: None }).expect("list"),
            serde_json::json!({})
        );
        assert_eq!(
            serde_json::to_value(SetGroupRequest {
                project_key: None,
                group_id: "id".into(),
                name: "Name".into()
            })
            .expect("set"),
            serde_json::json!({"groupId": "id", "name": "Name"})
        );
        assert_eq!(
            serde_json::to_value(MoveGroupRequest {
                group_id: "id".into(),
                direction: acp_thread::GroupMoveDirection::Down
            })
            .expect("move"),
            serde_json::json!({"groupId": "id", "direction": "down"})
        );
        let changed: GroupsChangedNotification =
            serde_json::from_value(serde_json::json!({})).expect("change");
        assert!(changed.project_key.is_empty());
    }
    use crate::acp::{ForegroundWork, drain_foreground_queue, v1::connect_client_future};
    use acp_thread::{AgentSessionList as _, SessionListUpdate};
    use agent_client_protocol::{Agent, Client, v1::ConnectionTo};
    use collections::HashMap;
    use futures::{StreamExt as _, channel::mpsc};
    use gpui::AppContext as _;
    use std::{
        cell::RefCell,
        rc::Rc,
        sync::{Arc, Mutex},
    };

    #[test]
    fn test_advertised_flags() {
        let meta = |entries: &[(&str, serde_json::Value)]| {
            acp::Meta::from_iter(
                entries
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.clone())),
            )
        };
        let capabilities = |entries: &[(&str, serde_json::Value)]| {
            acp::AgentCapabilities::new().meta(meta(entries))
        };
        let none = acp::AgentCapabilities::new();

        assert!(!advertises_sessions_changed(&none, None));
        assert!(!advertises_archive(&none, None));

        // Where ACP puts custom capabilities.
        let both = capabilities(&[
            (SESSIONS_CHANGED_META_KEY, true.into()),
            (ARCHIVE_META_KEY, true.into()),
        ]);
        assert!(advertises_sessions_changed(&both, None));
        assert!(advertises_archive(&both, None));
        let archive_only = capabilities(&[(ARCHIVE_META_KEY, true.into())]);
        assert!(!advertises_sessions_changed(&archive_only, None));
        assert!(advertises_archive(&archive_only, None));
        let not_a_bool = capabilities(&[(SESSIONS_CHANGED_META_KEY, "yes".into())]);
        assert!(!advertises_sessions_changed(&not_a_bool, None));

        // Where earlier releases put them.
        let old_place = meta(&[(SESSIONS_CHANGED_META_KEY, true.into())]);
        assert!(advertises_sessions_changed(&none, Some(&old_place)));
        assert!(!advertises_archive(&none, Some(&old_place)));
        assert!(advertises_sessions_changed(&archive_only, Some(&old_place)));

        // The capabilities win when both places name a flag.
        let withdrawn = capabilities(&[(ARCHIVE_META_KEY, false.into())]);
        let old_place = meta(&[(ARCHIVE_META_KEY, true.into())]);
        assert!(!advertises_archive(&withdrawn, Some(&old_place)));
        assert!(!advertises_extension(&none, "gorynych/groups"));
        assert!(advertises_extension(
            &capabilities(&[("gorynych/groups", true.into())]),
            "gorynych/groups"
        ));
    }

    #[gpui::test]
    async fn test_group_requests_are_capability_gated_and_round_trip(
        cx: &mut gpui::TestAppContext,
    ) {
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let _agent_task = cx.background_spawn(
            Agent
                .v1()
                .name("groups-agent")
                .on_receive_request(
                    async move |request: GetAttributesRequest, responder, _cx| {
                        responder.respond(AttributesResponse {
                            attributes: serde_json::Map::from_iter([(
                                "session".into(),
                                request.session_id.into(),
                            )]),
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: PatchAttributesRequest, responder, _cx| {
                        responder.respond(AttributesResponse {
                            attributes: request.patch,
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: ListGroupsRequest, responder, _cx| {
                        responder.respond(ListGroupsResponse {
                            groups: vec![acp_thread::SessionGroup {
                                group_id: request.project_key.unwrap_or_default(),
                                name: "Group".into(),
                            }],
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |request: SetGroupRequest, responder, _cx| {
                        responder.respond(SetGroupResponse {
                            group: acp_thread::SessionGroup {
                                group_id: request.group_id,
                                name: request.name,
                            },
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_request: DeleteGroupRequest, responder, _cx| {
                        responder.respond(serde_json::json!({}))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_transport),
        );
        let (connection_tx, connection_rx) = futures::channel::oneshot::channel();
        let _client_task = cx.background_spawn(Client.v1().name("groups-client").connect_with(
            client_transport,
            move |connection: ConnectionTo<Agent>| async move {
                connection_tx.send(connection).ok();
                futures::future::pending::<Result<(), agent_client_protocol::Error>>().await
            },
        ));
        let connection = connection_rx.await.expect("client connection");
        let mut list = AcpSessionList::new(connection, Default::default(), false);
        let session_id = acp_v2::SessionId::new("session-1");
        assert!(
            cx.update(|cx| list.list_groups("project", cx))
                .await
                .is_err()
        );
        assert!(
            cx.update(|cx| list.get_session_attributes(&session_id, cx))
                .await
                .is_err()
        );
        list.supports_groups = true;
        list.supports_session_attributes = true;
        assert_eq!(
            cx.update(|cx| list.get_session_attributes(&session_id, cx))
                .await
                .expect("get")["session"],
            "session-1"
        );
        let patch =
            serde_json::Map::from_iter([("gorynych/group".into(), serde_json::Value::Null)]);
        assert_eq!(
            cx.update(|cx| list.patch_session_attributes(&session_id, patch.clone(), cx))
                .await
                .expect("patch"),
            patch
        );
        let groups = cx
            .update(|cx| list.list_groups("project", cx))
            .await
            .expect("list");
        assert_eq!(groups[0].group_id, "project");
        let group = acp_thread::SessionGroup {
            group_id: "id".into(),
            name: "New".into(),
        };
        assert_eq!(
            cx.update(|cx| list.set_group("project", group.clone(), cx))
                .await
                .expect("set"),
            group
        );
        cx.update(|cx| list.delete_group("project", "id", cx))
            .await
            .expect("delete");
    }

    #[gpui::test]
    async fn test_archive_requests_and_listing_meta_reach_the_agent(cx: &mut gpui::TestAppContext) {
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let archive_requests = Arc::new(Mutex::new(Vec::new()));
        let listing_metas = Arc::new(Mutex::new(Vec::new()));
        let _agent_task = cx.background_spawn(
            Agent
                .v1()
                .name("archive-agent")
                .on_receive_request(
                    {
                        let archive_requests = archive_requests.clone();
                        async move |request: ArchiveSessionRequest, responder, _cx| {
                            let known = request.session_id == "known";
                            archive_requests
                                .lock()
                                .expect("archive requests")
                                .push((request.session_id, request.archived));
                            if known {
                                responder.respond(serde_json::json!({}))
                            } else {
                                responder
                                    .respond_with_error(acp::Error::resource_not_found(None).into())
                            }
                        }
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    {
                        let listing_metas = listing_metas.clone();
                        async move |request: acp::ListSessionsRequest, responder, _cx| {
                            listing_metas
                                .lock()
                                .expect("listing metas")
                                .push(request.meta);
                            responder.respond(acp::ListSessionsResponse::new(Vec::new()))
                        }
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_transport),
        );
        let (connection_tx, connection_rx) = futures::channel::oneshot::channel();
        let _client_task = cx.background_spawn(Client.v1().name("archive-client").connect_with(
            client_transport,
            move |connection: ConnectionTo<Agent>| async move {
                connection_tx.send(connection).ok();
                futures::future::pending::<Result<(), agent_client_protocol::Error>>().await
            },
        ));
        let connection = connection_rx.await.expect("client connection");

        let mut session_list = AcpSessionList::new(connection, Default::default(), false);
        let known = acp_v2::SessionId::new("known");
        cx.update(|cx| session_list.set_session_archived(&known, true, cx))
            .await
            .expect_err("an agent that doesn't advertise the archive gets no requests");

        session_list.supports_archive = true;
        cx.update(|cx| session_list.set_session_archived(&known, true, cx))
            .await
            .expect("archive a known session");
        let error = cx
            .update(|cx| {
                session_list.set_session_archived(&acp_v2::SessionId::new("unknown"), false, cx)
            })
            .await
            .expect_err("restore an unknown session");
        assert_eq!(
            acp_thread::ProtocolErrorInfo::from_error(&error).map(|info| info.code),
            Some(-32002)
        );
        assert_eq!(
            *archive_requests.lock().expect("archive requests"),
            [("known".to_string(), true), ("unknown".to_string(), false)]
        );

        let meta = acp_v2::Meta::from_iter([("gorynych/includeArchived".into(), true.into())]);
        cx.update(|cx| {
            session_list.list_sessions(
                acp_thread::AgentSessionListRequest {
                    meta: Some(meta.clone()),
                    ..Default::default()
                },
                cx,
            )
        })
        .await
        .expect("list sessions");
        assert_eq!(*listing_metas.lock().expect("listing metas"), [Some(meta)]);
    }

    #[gpui::test]
    async fn test_sessions_changed_notifications_reach_the_list_watcher(
        cx: &mut gpui::TestAppContext,
    ) {
        let (client_transport, agent_transport) = agent_client_protocol::Channel::duplex();
        let (agent_connection_tx, agent_connection_rx) = futures::channel::oneshot::channel();
        let _agent_task = cx.background_spawn(Agent.v1().name("changes-agent").connect_with(
            agent_transport,
            move |connection: ConnectionTo<agent_client_protocol::Client>| async move {
                agent_connection_tx.send(connection).ok();
                futures::future::pending::<Result<(), agent_client_protocol::Error>>().await
            },
        ));

        let (dispatch_tx, mut dispatch_rx) = mpsc::unbounded::<ForegroundWork>();
        let (connection_tx, connection_rx) = futures::channel::oneshot::channel();
        let _client_task = cx.background_spawn(connect_client_future(
            "zed-test",
            client_transport,
            dispatch_tx.clone(),
            connection_tx,
            futures::future::pending(),
        ));
        let client_connection = connection_rx.await.expect("client connection");
        let agent_connection = agent_connection_rx.await.expect("agent connection");

        let mut session_list = AcpSessionList::new(client_connection, Default::default(), false);
        session_list.supports_groups = true;
        let session_list = Rc::new(session_list);
        session_list.apply_change(SessionsChangedNotification {
            session_id: Some("unwatched".into()),
            change: SessionChange::Added,
        });
        assert!(
            session_list.updates_rx.is_empty(),
            "changes nobody watches are dropped"
        );
        let updates = cx
            .update(|cx| session_list.watch(cx))
            .expect("session list updates");
        let context = ClientContext {
            sessions: Rc::new(RefCell::new(HashMap::default())),
            session_list: Rc::new(RefCell::new(Some(session_list))),
            request_elicitations: cx.new(|_| acp_thread::ElicitationStore::default()),
            active_request_scopes: None,
            pending_session_updates: None,
            accepts_subagent_updates: false,
            auth_status: Default::default(),
            session_state: Rc::new(RefCell::new(
                crate::acp::v1::session_state::SessionStateExtension::from_enabled(false),
            )),
        };
        let _dispatch_task = cx.spawn(async move |mut cx| {
            while let Some(work) = dispatch_rx.next().await {
                work.run(&mut cx, &context);
            }
        });

        for (session_id, change) in [
            ("child-1", SessionChange::Added),
            ("child-1", SessionChange::Removed),
        ] {
            agent_connection
                .send_notification(SessionsChangedNotification {
                    session_id: Some(session_id.into()),
                    change,
                })
                .expect("send sessions_changed");
        }
        agent_connection
            .send_notification(
                agent_client_protocol::UntypedMessage::new(
                    "_gorynych/sessions_changed",
                    serde_json::json!({"sessionId": "child-2", "change": "archived"}),
                )
                .expect("untyped notification"),
            )
            .expect("send future change kind");
        agent_connection
            .send_notification(GroupsChangedNotification {
                project_key: "project".into(),
            })
            .expect("send groups changed");

        let mut received = Vec::new();
        for _ in 0..10 {
            cx.run_until_parked();
            drain_foreground_queue(&dispatch_tx)
                .await
                .expect("foreground queue");
            while let Ok(update) = updates.try_recv() {
                received.push(update);
            }
            if received.len() >= 4 {
                break;
            }
        }
        assert_eq!(received.len(), 4, "received {received:?}");
        assert!(matches!(received[0], SessionListUpdate::Refresh));
        assert!(matches!(
            &received[1],
            SessionListUpdate::SessionRemoved { session_id } if session_id.0.as_ref() == "child-1"
        ));
        assert!(matches!(received[2], SessionListUpdate::Refresh));
        assert!(
            matches!(&received[3], SessionListUpdate::GroupsChanged { project_key } if project_key == "project")
        );
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcNotification)]
#[notification(method = "_gorynych/groups_changed")]
#[serde(rename_all = "camelCase")]
pub struct GroupsChangedNotification {
    #[serde(default)]
    pub project_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/session_attributes/get", response = AttributesResponse)]
#[serde(rename_all = "camelCase")]
struct GetAttributesRequest {
    session_id: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/session_attributes/patch", response = AttributesResponse)]
#[serde(rename_all = "camelCase")]
struct PatchAttributesRequest {
    session_id: String,
    patch: acp_thread::SessionAttributes,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
struct AttributesResponse {
    attributes: acp_thread::SessionAttributes,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/groups/list", response = ListGroupsResponse)]
#[serde(rename_all = "camelCase")]
struct ListGroupsRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_key: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
struct ListGroupsResponse {
    groups: Vec<acp_thread::SessionGroup>,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/groups/set", response = SetGroupResponse)]
#[serde(rename_all = "camelCase")]
struct SetGroupRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_key: Option<String>,
    group_id: String,
    name: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
struct SetGroupResponse {
    group: acp_thread::SessionGroup,
}
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/groups/delete", response = serde_json::Value)]
#[serde(rename_all = "camelCase")]
struct DeleteGroupRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    project_key: Option<String>,
    group_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_gorynych/groups/move", response = serde_json::Value)]
#[serde(rename_all = "camelCase")]
struct MoveGroupRequest {
    group_id: String,
    direction: acp_thread::GroupMoveDirection,
}

#[cfg(test)]
fn advertises_extension(capabilities: &acp::AgentCapabilities, key: &str) -> bool {
    advertises(capabilities.meta.as_ref(), None, key)
}

pub(in crate::acp) fn handle_groups_changed(
    notification: GroupsChangedNotification,
    _cx: &mut AsyncApp,
    context: &ClientContext,
) {
    if let Some(list) = context.session_list.borrow().clone() {
        if list.supports_groups && list.updates_tx.receiver_count() > 1 {
            if let Err(error) =
                list.updates_tx
                    .try_send(acp_thread::SessionListUpdate::GroupsChanged {
                        project_key: notification.project_key,
                    })
            {
                log::warn!("Failed to forward a groups change: {error}");
            }
        }
    }
}

impl AcpSessionList {
    pub(super) fn send_get_attributes(
        &self,
        session_id: &acp_v2::SessionId,
        cx: &mut App,
    ) -> Task<Result<acp_thread::SessionAttributes>> {
        if !self.supports_session_attributes {
            return Task::ready(Err(anyhow!("session attributes not supported")));
        }
        let connection = self.connection.clone();
        let request = GetAttributesRequest {
            session_id: session_id.0.to_string(),
        };
        cx.foreground_executor().spawn(async move {
            Ok(connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?
                .attributes)
        })
    }
    pub(super) fn send_patch_attributes(
        &self,
        session_id: &acp_v2::SessionId,
        patch: acp_thread::SessionAttributes,
        cx: &mut App,
    ) -> Task<Result<acp_thread::SessionAttributes>> {
        if !self.supports_session_attributes {
            return Task::ready(Err(anyhow!("session attributes not supported")));
        }
        let connection = self.connection.clone();
        let request = PatchAttributesRequest {
            session_id: session_id.0.to_string(),
            patch,
        };
        cx.foreground_executor().spawn(async move {
            Ok(connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?
                .attributes)
        })
    }
    pub(super) fn send_list_groups(
        &self,
        project_key: &str,
        cx: &mut App,
    ) -> Task<Result<Vec<acp_thread::SessionGroup>>> {
        if !self.supports_groups {
            return Task::ready(Err(anyhow!("session groups not supported")));
        }
        let connection = self.connection.clone();
        let request = ListGroupsRequest {
            project_key: (!self.supports_service_groups).then(|| project_key.to_owned()),
        };
        cx.foreground_executor().spawn(async move {
            Ok(connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?
                .groups)
        })
    }
    pub(super) fn send_set_group(
        &self,
        project_key: &str,
        group: acp_thread::SessionGroup,
        cx: &mut App,
    ) -> Task<Result<acp_thread::SessionGroup>> {
        if !self.supports_groups {
            return Task::ready(Err(anyhow!("session groups not supported")));
        }
        let connection = self.connection.clone();
        let request = SetGroupRequest {
            project_key: (!self.supports_service_groups).then(|| project_key.to_owned()),
            group_id: group.group_id,
            name: group.name,
        };
        cx.foreground_executor().spawn(async move {
            Ok(connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?
                .group)
        })
    }
    pub(super) fn send_delete_group(
        &self,
        project_key: &str,
        group_id: &str,
        cx: &mut App,
    ) -> Task<Result<()>> {
        if !self.supports_groups {
            return Task::ready(Err(anyhow!("session groups not supported")));
        }
        let connection = self.connection.clone();
        let request = DeleteGroupRequest {
            project_key: (!self.supports_service_groups).then(|| project_key.to_owned()),
            group_id: group_id.to_owned(),
        };
        cx.foreground_executor().spawn(async move {
            connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?;
            Ok(())
        })
    }

    pub(super) fn send_move_group(
        &self,
        group_id: &str,
        direction: acp_thread::GroupMoveDirection,
        cx: &mut App,
    ) -> Task<Result<()>> {
        if !self.supports_service_groups {
            return Task::ready(Err(anyhow!("service groups not supported")));
        }
        let connection = self.connection.clone();
        let request = MoveGroupRequest {
            group_id: group_id.to_owned(),
            direction,
        };
        cx.foreground_executor().spawn(async move {
            connection
                .request(request)
                .await
                .map_err(crate::acp::map_acp_error)?;
            Ok(())
        })
    }
}
